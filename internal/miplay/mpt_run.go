package miplay

import (
	"log/slog"
	"time"
)

// runMPTMedia runs the UDP KCP (MPT) media receiver for one session until the
// session context ends. mptPort is the client_port advertised in SETUP.
//
// Decoding happens on the UDP receive goroutine; blocks are then queued and
// paced by a separate playout goroutine so that a schedule wait never blocks
// the KCP receiver (which would stall ACKs and the sender).
func (r *Receiver) runMPTMedia(ctxDone <-chan struct{}, report *sessionRuntime, logger *slog.Logger, mptPort int, onFirst func()) error {
	if logger == nil {
		logger = slog.Default()
	}
	scheduler := newPlayoutScheduler(report.TimeOffsetUS(), 0, r.timerOffset, logger)
	servo := newSyncServo("/host-asound/card0/pcm0p/sub0/status", report.TimeOffsetUS(), r.timerOffset, logger)
	// Write one aplay buffer ahead (as before); the ffmpeg stdin pipe is
	// shrunk in the pipeline so that ahead-of-time writes cannot pile up
	// hundreds of milliseconds there.
	servo.setLead(int64(r.cfg.MiPlayAlsaBufferUS))
	scheduler.getLead = servo.lead
	// PCM trim disabled: dropping PCM bytes at a 192-bytes/ms granularity
	// audibly distorts (the PC receiver drops only a few bytes at a time and
	// has its own position feedback).
	r.pipeline.SetPCMTrim(servo.takePCMTrim)
	servo.start()
	queue := make(chan queuedTS, 2048)

	// Playout goroutine: waits for each block's presentation time, then feeds
	// the ffmpeg/aplay pipeline.
	playDone := make(chan struct{})
	go func() {
		defer close(playDone)
		first := true
		for item := range queue {
			// Closed-loop catch-up: if the ALSA playback position trails the
			// timeline (servo measured a negative offset), drop a few access
			// units instead of letting the lag persist.
			if item.hasPTS && servo.shouldSkip(21_333) {
				continue
			}
			scheduler.wait(item.pts, item.hasPTS)
			if !r.pipeline.Running() {
				if startErr := r.pipeline.Start(); startErr != nil {
					logger.Warn("mpt pipeline start failed", "error", startErr)
					continue
				}
			}
			if first && item.hasPTS {
				// The first block written after the sink started is the media
				// position at hw_ptr == 0.
				servo.markFirstPTS(item.pts * 1000 / 90)
			}
			if writeErr := r.pipeline.Write(item.ts); writeErr != nil {
				logger.Warn("mpt pipeline write failed", "error", writeErr)
				continue
			}
			if item.hasPTS {
				servo.markLastPTS(item.pts * 1000 / 90)
			}
			report.addMedia(int64(len(item.ts)))
			report.clearPause()
			if first {
				first = false
				logger.Info("miplay first media payload decoded", "ts_bytes", len(item.ts))
				if onFirst != nil {
					onFirst()
				}
			}
		}
	}()

	var carry []byte
	socket, err := newMPTUDPSocket(mptPort, func(stream []byte) {
		rtpScanDecoder(stream, &carry, func(ts []byte) {
			if len(ts) == 0 {
				return
			}
			pts, hasPTS := extractFirstPTS(ts)
			select {
			case queue <- queuedTS{ts: append([]byte(nil), ts...), pts: pts, hasPTS: hasPTS}:
			default:
				// Queue full: the sender is ahead of real time by more than the
				// buffer. Drop this block instead of blocking the KCP ACK path.
				logger.Warn("playout queue full, dropping block", "bytes", len(ts))
			}
		})
	})
	if err != nil {
		close(queue)
		<-playDone
		return err
	}
	logger.Info("mpt udp receiver listening", "port", mptPort)
	done := make(chan struct{})
	go func() {
		socket.Serve()
		close(done)
	}()
	select {
	case <-ctxDone:
	case <-done:
	}
	socket.Close()
	servo.stop()
	close(queue)
	<-playDone
	return nil
}

type queuedTS struct {
	ts     []byte
	pts    int64
	hasPTS bool
}

// playoutScheduler uses the phone's clock (TIME_OFFSET + SyncEx offset) as the
// common timeline to decide when a TS block is due for playback. Official
// relationship (MiPlayWfdMediaClock.CreateTabletTimeOffsetMicroseconds):
//
//	TIME_OFFSET = source_now - first_audio_PTS + playback_delay
//	due_local_us = PTS_90k * 1e6 / 90000 + TIME_OFFSET_us - clockOffset_us
//
// with clockOffset_us = phone_monotonic - local_unix from SyncEx.
type playoutScheduler struct {
	timeOffsetUS int64
	leadUS       int64 // aplay buffer: write this much before the due instant
	getLead      func() int64 // dynamic lead from the sync servo (may be nil)
	getOffset    func() (int64, bool)
	logger       *slog.Logger

	started   bool
	logged    int
	waitedUS  int64
	lateUS    int64
	lateCount int
	lastLogAt int64
}

func newPlayoutScheduler(timeOffsetUS int64, leadUS int64, getOffset func() (int64, bool), logger *slog.Logger) *playoutScheduler {
	if logger == nil {
		logger = slog.Default()
	}
	return &playoutScheduler{timeOffsetUS: timeOffsetUS, leadUS: leadUS, getOffset: getOffset, logger: logger}
}

func (s *playoutScheduler) currentLead() int64 {
	if s.getLead != nil {
		return s.getLead()
	}
	return s.leadUS
}

func (s *playoutScheduler) wait(pts int64, hasPTS bool) {
	if !hasPTS {
		return
	}
	offset, haveOffset := s.getOffset()
	if !haveOffset || s.timeOffsetUS == 0 {
		return
	}
	nowUS := time.Now().UnixMicro()
	// The frame is audible after the pipeline latency (mostly the aplay
	// buffer), so feed it leadUS before its due instant.
	dueUS := pts*1000/90 + s.timeOffsetUS - offset - s.currentLead()
	late := nowUS - dueUS
	if !s.started {
		s.started = true
		s.logger.Info("playout scheduler anchored",
			"pts", pts, "pts_sec", float64(pts)/90000.0,
			"late_ms", float64(late)/1000.0,
			"time_offset_us", s.timeOffsetUS, "clock_offset_us", offset)
		return
	}
	if s.logged < 8 {
		s.logged++
		s.logger.Info("playout scheduler ts", "pts", pts, "pts_sec", float64(pts)/90000.0,
			"late_ms", float64(late)/1000.0)
	}
	if late > 0 {
		if late > 20000 {
			s.lateUS += late
			s.lateCount++
		}
		s.maybeLog(nowUS, late)
		return
	}
	waitUS := dueUS - nowUS
	// Upper bound: a wild due time (bad PTS / reanchor) must not stall the
	// playout goroutine for seconds.
	if waitUS > 2_000_000 {
		s.maybeLog(nowUS, late)
		return
	}
	if waitUS > 0 {
		s.waitedUS += waitUS
		time.Sleep(time.Duration(waitUS) * time.Microsecond)
	}
	s.maybeLog(nowUS, late)
}

func (s *playoutScheduler) maybeLog(nowUS int64, lateUS int64) {
	if nowUS-s.lastLogAt < 2_000_000 {
		return
	}
	s.lastLogAt = nowUS
	avgLate := int64(0)
	if s.lateCount > 0 {
		avgLate = s.lateUS / int64(s.lateCount)
	}
	s.logger.Info("playout scheduler",
		"late_ms", float64(lateUS)/1000.0,
		"avg_late_ms", float64(avgLate)/1000.0,
		"late_count", s.lateCount,
		"waited_ms", float64(s.waitedUS)/1000.0)
}

// extractFirstPTS returns the PTS of the first TS packet that carries one.
func extractFirstPTS(ts []byte) (int64, bool) {
	for off := 0; off+mpegtsPacketSize <= len(ts); off += mpegtsPacketSize {
		if pts, ok := extractPTS(ts[off : off+mpegtsPacketSize]); ok {
			return pts, true
		}
	}
	return 0, false
}
