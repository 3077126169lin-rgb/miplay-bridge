package miplay

import (
	"encoding/binary"
	"net"
)

// MPT is Xiaomi's KCP-backed transport for the reverse-WFD media stream.
// The phone sends KCP segments over UDP to the client_port advertised in the
// SETUP Transport header, and the KCP payload carries a plain RTP byte stream
// (RTP header + MPEG-TS, SSRC 0xDEADBEEF).
const (
	mptConv       = 0x1234
	mptHeaderSize = 24
	mptCmdPush    = 81
	mptCmdAck     = 82
	mptWnd        = 256
)

type kcpSegment struct {
	conv    uint32
	cmd     uint8
	frg     uint8
	wnd     uint16
	ts      uint32
	sn      uint32
	una     uint32
	length  uint32
	payload []byte
}

func decodeKCPSegment(data []byte) (kcpSegment, bool) {
	if len(data) < mptHeaderSize {
		return kcpSegment{}, false
	}
	seg := kcpSegment{
		conv:   binary.LittleEndian.Uint32(data[0:4]),
		cmd:    data[4],
		frg:    data[5],
		wnd:    binary.LittleEndian.Uint16(data[6:8]),
		ts:     binary.LittleEndian.Uint32(data[8:12]),
		sn:     binary.LittleEndian.Uint32(data[12:16]),
		una:    binary.LittleEndian.Uint32(data[16:20]),
		length: binary.LittleEndian.Uint32(data[20:24]),
	}
	if seg.length > uint32(len(data)-mptHeaderSize) {
		return kcpSegment{}, false
	}
	seg.payload = data[mptHeaderSize : mptHeaderSize+int(seg.length)]
	return seg, true
}

// encodeKCPAck builds a KCP ACK segment (cmd=82) acknowledging sn with una.
func encodeKCPAck(conv, sn, una uint32, wnd uint16, ts uint32) []byte {
	buf := make([]byte, mptHeaderSize)
	binary.LittleEndian.PutUint32(buf[0:4], conv)
	buf[4] = mptCmdAck
	buf[5] = 0
	binary.LittleEndian.PutUint16(buf[6:8], wnd)
	binary.LittleEndian.PutUint32(buf[8:12], ts)
	binary.LittleEndian.PutUint32(buf[12:16], sn)
	binary.LittleEndian.PutUint32(buf[16:20], una)
	binary.LittleEndian.PutUint32(buf[20:24], 0)
	return buf
}

// kcpReceiver reassembles the in-order KCP byte stream from UDP datagrams and
// returns the ACK segments to send back to the peer.
type kcpReceiver struct {
	conv   uint32
	rcvNxt uint32
	rcvBuf map[uint32][]byte
}

func newKCPReceiver() *kcpReceiver {
	return &kcpReceiver{conv: mptConv, rcvBuf: make(map[uint32][]byte)}
}

// Feed consumes one datagram and returns the newly available stream bytes
// plus the ACK segments that must be sent back to the sender.
func (k *kcpReceiver) Feed(data []byte) (stream []byte, acks [][]byte) {
	for {
		seg, ok := decodeKCPSegment(data)
		if !ok {
			break
		}
		n := mptHeaderSize + int(seg.length)
		if n <= 0 || n > len(data) {
			break
		}
		if seg.conv == k.conv && seg.cmd == mptCmdPush {
			if seg.sn == k.rcvNxt {
				stream = append(stream, seg.payload...)
				k.rcvNxt++
				for {
					next, has := k.rcvBuf[k.rcvNxt]
					if !has {
						break
					}
					stream = append(stream, next...)
					delete(k.rcvBuf, k.rcvNxt)
					k.rcvNxt++
				}
			} else if seg.sn > k.rcvNxt {
				if _, dup := k.rcvBuf[seg.sn]; !dup {
					k.rcvBuf[seg.sn] = append([]byte(nil), seg.payload...)
				}
			}
			acks = append(acks, encodeKCPAck(k.conv, seg.sn, k.rcvNxt, mptWnd, seg.ts))
		}
		if n == len(data) {
			break
		}
		data = data[n:]
	}
	return stream, acks
}

// rtpScanDecoder turns the KCP byte stream (which carries RTP packets with
// MPEG-TS payloads) into a continuous MPEG-TS byte stream for ffmpeg.
func rtpScanDecoder(data []byte, carry *[]byte, onTS func([]byte)) {
	buf := append(append([]byte(nil), (*carry)...), data...)
	*carry = nil
	for i := 0; i+12 < len(buf); i++ {
		if buf[i] != 0x80 {
			continue
		}
		if buf[i+1]&0x7F != 33 {
			continue
		}
		cc := int(buf[i] & 0x0F)
		hdr := 12 + cc*4
		if i+hdr+mpegtsPacketSize > len(buf) {
			break
		}
		if buf[i+hdr] != 0x47 {
			continue
		}
		run := 1
		for i+hdr+(run+1)*mpegtsPacketSize <= len(buf) && buf[i+hdr+run*mpegtsPacketSize] == 0x47 {
			run++
		}
		if run == 0 {
			continue
		}
		n := run * mpegtsPacketSize
		onTS(buf[i+hdr : i+hdr+n])
		i += hdr + n - 1
	}
	if len(buf) > 4 {
		*carry = append([]byte(nil), buf[len(buf)-4:]...)
	}
}

// mptUDPSocket receives UDP datagrams on the negotiated MPT client_port and
// sends KCP ACKs back to the sender so its send window keeps moving.
type mptUDPSocket struct {
	conn     *net.UDPConn
	kcp      *kcpReceiver
	onStream func([]byte)
}

func newMPTUDPSocket(port int, onStream func([]byte)) (*mptUDPSocket, error) {
	conn, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4zero, Port: port})
	if err != nil {
		return nil, err
	}
	return &mptUDPSocket{conn: conn, kcp: newKCPReceiver(), onStream: onStream}, nil
}

func (s *mptUDPSocket) Serve() {
	buf := make([]byte, 64*1024)
	for {
		n, remote, err := s.conn.ReadFromUDP(buf)
		if err != nil {
			return
		}
		if n == 0 {
			continue
		}
		stream, acks := s.kcp.Feed(buf[:n])
		for _, ack := range acks {
			_, _ = s.conn.WriteToUDP(ack, remote)
		}
		if len(stream) > 0 {
			s.onStream(stream)
		}
	}
}

func (s *mptUDPSocket) Close() error { return s.conn.Close() }
