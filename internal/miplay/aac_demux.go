package miplay

// aacDemuxer extracts ADTS AAC frames from an MPEG-TS stream so that a raw
// AAC decoder (fdk-aac) can be fed directly, without ffmpeg in the loop.
//
// Stream layout: MPEG-TS (188-byte packets) -> PES (stream id 0xC0) -> ADTS.
// Each PES carries one AAC access unit (~21.3 ms).
type aacDemuxer struct {
	audioPID uint16
	buf      []byte // unparsed bytes: PES payload + partial ADTS frames
}

func newAACDemuxer() *aacDemuxer {
	return &aacDemuxer{}
}

// Feed consumes MPEG-TS bytes and returns the complete ADTS frames available
// so far. Partial frames are retained for the next call.
func (d *aacDemuxer) Feed(ts []byte) []byte {
	for len(ts) >= mpegtsPacketSize {
		pkt := ts[:mpegtsPacketSize]
		ts = ts[mpegtsPacketSize:]
		if pkt[0] != 0x47 {
			continue
		}
		pid := uint16(pkt[1]&0x1f)<<8 | uint16(pkt[2])
		pusi := pkt[1]&0x40 != 0
		adapt := (pkt[3] >> 4) & 3
		off := 4
		if adapt == 2 {
			continue
		}
		if adapt == 3 {
			off = 5 + int(pkt[4])
			if off > len(pkt) {
				continue
			}
		}
		payload := pkt[off:]
		if pusi && len(payload) >= 9 && payload[0] == 0x00 && payload[1] == 0x00 && payload[2] == 0x01 {
			sid := payload[3]
			if sid == 0xC0 && d.audioPID == 0 {
				d.audioPID = pid
			}
			if pid == d.audioPID {
				hdr := 9 + int(payload[8])
				if hdr < len(payload) {
					d.buf = append(d.buf, payload[hdr:]...)
				}
			}
			continue
		}
		if pid == d.audioPID && d.audioPID != 0 {
			d.buf = append(d.buf, payload...)
		}
	}

	// Extract complete ADTS frames from the buffer; keep any partial tail.
	out := make([]byte, 0, len(d.buf))
	i := 0
	for i+7 <= len(d.buf) {
		if d.buf[i] == 0xFF && d.buf[i+1]&0xF0 == 0xF0 {
			frameLen := int(d.buf[i+3]&0x03)<<11 | int(d.buf[i+4])<<3 | int(d.buf[i+5]&0xE0)>>5
			if frameLen >= 7 && i+frameLen <= len(d.buf) {
				out = append(out, d.buf[i:i+frameLen]...)
				i += frameLen
				continue
			}
			if frameLen >= 7 && i+frameLen > len(d.buf) {
				break // wait for more data
			}
		}
		i++
	}
	if i > 0 {
		d.buf = d.buf[i:]
	}
	return out
}
