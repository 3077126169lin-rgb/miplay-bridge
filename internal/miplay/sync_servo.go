package miplay

import (
	"bufio"
	"log/slog"
	"os"
	"strconv"
	"strings"
	"sync/atomic"
	"time"
)

// syncServo implements the official SyncPlayer closed loop: it compares the
// media position that is actually being heard (derived from the ALSA hardware
// pointer) against the position that should be playing now (phone clock minus
// TIME_OFFSET), like the PC receiver's SyncPlayer::checkSyncStatus:
//
//	heard_media_us = firstBlockPTSus + hw_ptr * 1e6 / 48000
//	expected_us    = (nowLocalUs + clockOffsetUs) - timeOffsetUs
//	offset         = heard_media_us - expected_us
//
// offset < 0 means the heard position trails the timeline (we are late).
// Feeding earlier does not help (data only piles up in the pipeline buffers),
// so a late stream is corrected by dropping a few access units to catch up.
type syncServo struct {
	statusPath string // /host-asound/card0/pcm0p/sub0/status
	timeOffset int64
	getClock   func() (int64, bool) // phone - local clock offset (us)
	logger     *slog.Logger

	leadUS      atomic.Int64
	firstPTSUS  atomic.Int64 // media position (us) at hw_ptr == 0
	lastPTS     atomic.Int64 // media position (us) of the latest written block
	hasFirst    atomic.Bool
	skipBudget  atomic.Int64 // microseconds of media to drop to catch up
	trimBytes   atomic.Int64 // PCM bytes pending drop (SyncPlayer outPCM style)
	stopCh      chan struct{}
	lastOffset  atomic.Int64
}

func newSyncServo(statusPath string, timeOffsetUS int64, getClock func() (int64, bool), logger *slog.Logger) *syncServo {
	if logger == nil {
		logger = slog.Default()
	}
	return &syncServo{statusPath: statusPath, timeOffset: timeOffsetUS, getClock: getClock, logger: logger, stopCh: make(chan struct{})}
}

func (s *syncServo) setLead(us int64) { s.leadUS.Store(us) }
func (s *syncServo) lead() int64      { return s.leadUS.Load() }
func (s *syncServo) offset() int64    { return s.lastOffset.Load() }

// shouldSkip reports whether the playout loop should drop the next block to
// catch up. It decrements the skip budget by the block's duration.
func (s *syncServo) shouldSkip(durationUS int64) bool {
	// Dropping AAC access units breaks the decoder (aplay underruns, audio
	// stalls). Keep the stream intact; only measure, never drop.
	return false
}

// markFirstPTS records the media position of the first block written after the
// audio sink started: hw_ptr == 0 corresponds to this PTS.
func (s *syncServo) markFirstPTS(ptsUS int64) {
	if s.hasFirst.CompareAndSwap(false, true) {
		s.firstPTSUS.Store(ptsUS)
	}
}

func (s *syncServo) start() {
	go func() {
		ticker := time.NewTicker(500 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-s.stopCh:
				return
			case <-ticker.C:
				s.tick()
			}
		}
	}()
}

func (s *syncServo) stop() {
	select {
	case <-s.stopCh:
	default:
		close(s.stopCh)
	}
}

func (s *syncServo) tick() {
	if !s.hasFirst.Load() {
		return
	}
	hw, appl, ok := readALSAStatus(s.statusPath)
	if !ok || hw <= 0 {
		return
	}
	clock, haveClock := s.getClock()
	if !haveClock {
		return
	}
	now := time.Now().UnixMicro()
	heardUS := s.firstPTSUS.Load() + hw*1_000_000/48000
	expectedUS := now + clock - s.timeOffset
	offsetUS := heardUS - expectedUS
	s.lastOffset.Store(offsetUS)

	// Pending audio inside the pipeline (ffmpeg input buffer + aplay buffer):
	// how far the last written PTS is ahead of what has been played.
	lastPts := s.lastPTS.Load()
	backlogUS := int64(0)
	if lastPts > 0 {
		backlogUS = (lastPts - s.firstPTSUS.Load()) - appl*1_000_000/48000
	}
	// PC SyncPlayer outPCM style: when the heard position trails the timeline
	// (offset < 0), drop a tiny amount of PCM each tick (4 bytes = one stereo
	// s16 sample). Larger drops starve aplay (underrun) and audibly distort.
	if offsetUS < -2_000 {
		s.trimBytes.Add(4)
	}
	s.logger.Debug("sync servo", "offset_us", offsetUS, "hw_ptr", hw,
		"appl_ptr", appl, "backlog_us", backlogUS,
		"heard_us", heardUS, "expected_us", expectedUS,
		"trim_pending_bytes", s.trimBytes.Load())
}

// markLastPTS records the PTS (microseconds) of the most recent block written
// to the pipeline, for backlog diagnostics.
func (s *syncServo) markLastPTS(ptsUS int64) { s.lastPTS.Store(ptsUS) }

// takePCMTrim returns the PCM bytes the pump should drop now (0 = none) and
// resets the trim budget. Called from the PCM pump goroutine.
// PCM is s16le stereo 48 kHz: 4 bytes per frame, 192 bytes per millisecond.
func (s *syncServo) takePCMTrim() int64 {
	b := s.trimBytes.Load()
	if b <= 0 {
		return 0
	}
	// Hand out at most one decoded frame's worth per call (a 1024-sample stereo
	// s16 frame is 4096 bytes), rounded down to whole 4-byte samples.
	take := b
	if take > 4096 {
		take = 4096
	}
	take &^= 3
	if take <= 0 {
		return 0
	}
	if s.trimBytes.Add(-take) <= 0 {
		s.trimBytes.Store(0)
	}
	return take
}

// readALSAStatus reads hw_ptr (frames played) and appl_ptr (frames written)
// from the proc status file.
func readALSAStatus(path string) (hw, appl int64, ok bool) {
	f, err := os.Open(path)
	if err != nil {
		return 0, 0, false
	}
	defer f.Close()
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		line := sc.Text()
		var dst *int64
		switch {
		case strings.HasPrefix(line, "hw_ptr"):
			dst = &hw
		case strings.HasPrefix(line, "appl_ptr"):
			dst = &appl
		default:
			continue
		}
		parts := strings.SplitN(line, ":", 2)
		if len(parts) != 2 {
			continue
		}
		if v, err := strconv.ParseInt(strings.TrimSpace(parts[1]), 10, 64); err == nil {
			*dst = v
		}
	}
	return hw, appl, hw > 0
}
