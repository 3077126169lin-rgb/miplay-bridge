package miplay

import (
	"time"
)

// ptsScheduler paces MPEG-TS delivery to the pipeline so playback lines up
// with the source clock. The phone sends a TIME_OFFSET (microseconds) with
// its RTSP handshake; each TS packet carries a PTS in its PES header (33-bit,
// 90 kHz). We hold frames until their presentation time relative to the first
// frame, which takes the ~aplay buffer out of the end-to-end latency budget.
type ptsScheduler struct {
	timeOffsetUS int64
	speed        int64 // 90000 ticks per second
	started      bool
	firstPTS     int64 // 90 kHz
	firstAt      time.Time
	lastPTS      int64
	lastAt       time.Time
}

func newPTSScheduler(timeOffsetUS int64) *ptsScheduler {
	return &ptsScheduler{timeOffsetUS: timeOffsetUS, speed: 90000}
}

// splitTS returns the individual 188-byte TS packets.
func splitTS(ts []byte) [][]byte {
	var out [][]byte
	for len(ts) >= mpegtsPacketSize {
		out = append(out, ts[:mpegtsPacketSize])
		ts = ts[mpegtsPacketSize:]
	}
	return out
}

// extractPTS scans a TS packet for a PES header (start code 0x000001 + PTS
// flags) and returns the 90 kHz PTS. ok is false when the packet carries no
// PTS (PAT/PMT/null packets).
func extractPTS(pkt []byte) (int64, bool) {
	if len(pkt) < 188 || pkt[0] != 0x47 {
		return 0, false
	}
	pusi := pkt[1]&0x40 != 0
	if !pusi {
		return 0, false
	}
	adaptation := (pkt[3] >> 4) & 0x03
	offset := 4
	if adaptation == 2 {
		return 0, false
	}
	if adaptation == 3 {
		if len(pkt) < 6 {
			return 0, false
		}
		offset = 5 + int(pkt[4])
	}
	if offset+14 > len(pkt) {
		return 0, false
	}
	// PES start code prefix 0x000001
	if pkt[offset] != 0x00 || pkt[offset+1] != 0x00 || pkt[offset+2] != 0x01 {
		return 0, false
	}
	flags := pkt[offset+7] >> 6
	if flags&0x02 == 0 {
		return 0, false
	}
	p := pkt[offset+9:]
	// PES PTS field: 4-bit prefix | PTS[32:30] | marker | PTS[29:22] |
	// PTS[21:15] | marker | PTS[14:7] | PTS[6:0] | marker.
	pts := int64(p[0]>>1&0x07)<<30 |
		int64(p[1])<<22 |
		int64(p[2]>>1&0x7f)<<15 |
		int64(p[3])<<7 |
		int64(p[4]>>1&0x7f)
	return pts, true
}

// pace blocks until the packet's presentation time is due.
func (s *ptsScheduler) pace(pkt []byte) {
	pts, ok := extractPTS(pkt)
	if !ok {
		return
	}
	now := time.Now()
	if !s.started {
		s.started = true
		s.firstPTS = pts
		s.firstAt = now
		s.lastPTS = pts
		s.lastAt = now
		return
	}
	ok2 := s.paceTarget(pts, now)
	_ = ok2
}

// paceTarget waits for the frame's due time; returns true when it slept.
func (s *ptsScheduler) paceTarget(pts int64, now time.Time) bool {
	deltaTicks := pts - s.lastPTS
	// Handle 33-bit PTS wrap.
	if deltaTicks < -(1 << 32) {
		deltaTicks += 1 << 33
	} else if deltaTicks > (1 << 32) {
		deltaTicks -= 1 << 33
	}
	if deltaTicks < 0 {
		return false
	}
	due := s.lastAt.Add(time.Duration(float64(deltaTicks) / float64(s.speed) * float64(time.Second)))
	if wait := due.Sub(now); wait > 0 {
		time.Sleep(wait)
	} else if wait < -time.Second {
		// Fell far behind: resync to now to avoid a runaway schedule.
		s.lastAt = now
		s.lastPTS = pts
		return false
	}
	s.lastPTS = pts
	s.lastAt = due
	return true
}
