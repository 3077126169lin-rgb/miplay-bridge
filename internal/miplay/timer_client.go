package miplay

import (
	"encoding/binary"
	"fmt"
	"log/slog"
	"net"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// timerEndpointHostPort converts the official wfd_timer_server_port value
// ("<u32 decimal ip>:<port>") into an "ip:port" UDP address.
// 3232261357 -> 0xC0A864ED -> 192.168.100.237
func timerEndpointHostPort(endpoint string) (string, error) {
	parts := strings.Split(endpoint, ":")
	if len(parts) != 2 {
		return "", fmt.Errorf("bad timer endpoint %q", endpoint)
	}
	ipRaw, err := strconv.ParseUint(parts[0], 10, 32)
	if err != nil {
		return "", fmt.Errorf("bad timer endpoint ip %q: %w", endpoint, err)
	}
	port, err := strconv.Atoi(parts[1])
	if err != nil || port <= 0 || port > 65535 {
		return "", fmt.Errorf("bad timer endpoint port %q", endpoint)
	}
	ip := net.IPv4(byte(ipRaw>>24), byte(ipRaw>>16), byte(ipRaw>>8), byte(ipRaw))
	return fmt.Sprintf("%s:%d", ip.String(), port), nil
}

// timerSyncPacket is the 40-byte SyncEx UDP wire format (little-endian):
//
//	0x00 u64 : client send timestamp (t1), echoed by the source
//	0x08 u64 : client receive timestamp (t4), written locally after recv
//	0x10 u64 : source SEND timestamp (t3)    [tablet reply layout]
//	0x18 u64 : source RECEIVE timestamp (t2) [tablet reply layout]
//	0x20 u32 : sequence number, echoed by the source
//	0x24 u32 : reserved
//
// Note: the legacy Windows reply layout puts receive at +16 and send at +24;
// the phone (tablet) reply puts send at +16 and receive at +24. See
// MiPlayWfdTimerPacketCodec.CreateTabletResponse.
type timerSyncPacket struct {
	raw [40]byte
}

func (p *timerSyncPacket) t1() uint64 { return binary.LittleEndian.Uint64(p.raw[0x00:]) }
func (p *timerSyncPacket) t4() uint64 { return binary.LittleEndian.Uint64(p.raw[0x08:]) }
func (p *timerSyncPacket) t2() uint64 { return binary.LittleEndian.Uint64(p.raw[0x18:]) } // source receive
func (p *timerSyncPacket) t3() uint64 { return binary.LittleEndian.Uint64(p.raw[0x10:]) } // source send
func (p *timerSyncPacket) seq() uint32 {
	return binary.LittleEndian.Uint32(p.raw[0x20:])
}
func (p *timerSyncPacket) setT1(v uint64) { binary.LittleEndian.PutUint64(p.raw[0x00:], v) }
func (p *timerSyncPacket) setT4(v uint64) { binary.LittleEndian.PutUint64(p.raw[0x08:], v) }
func (p *timerSyncPacket) setSeq(v uint32) {
	binary.LittleEndian.PutUint32(p.raw[0x20:], v)
}

// timerSyncSample is one completed SyncEx round, matching the official
// MiPlayTimerSample: T1/T4 on the local clock, T2/T3 on the source clock.
type timerSyncSample struct {
	t1, t2, t3, t4 int64
}

// roundTripUs = (T4-T1) - (T3-T2), the official TimerAlgorithm::unitRound.
func (s timerSyncSample) roundTripUs() int64 {
	return (s.t4 - s.t1) - (s.t3 - s.t2)
}

// offsetUs = ((T2-T1)+(T3-T4))/2 with p=0.5, the official unitOffset.
func (s timerSyncSample) offsetUs() int64 {
	return ((s.t2 - s.t1) + (s.t3 - s.t4)) / 2
}

// midpointUs = T1 + (T4-T1)/2, the local reference instant of the sample.
func (s timerSyncSample) midpointUs() int64 {
	return s.t1 + (s.t4-s.t1)/2
}

// linearRegression is the sliding-window least-squares fit from the official
// MiPlayLinearRegression (mirror::LinearRegression), used for clock drift.
type linearRegression struct {
	maxWindow []point2
}

type point2 struct {
	x, y float64
}

func (r *linearRegression) add(x, y float64) {
	if x != x || y != y { // NaN
		return
	}
	r.maxWindow = append(r.maxWindow, point2{x, y})
	if len(r.maxWindow) > 32 {
		r.maxWindow = r.maxWindow[1:]
	}
}

func (r *linearRegression) tryApproximateLine() (slope, intercept float64, ok bool) {
	if len(r.maxWindow) < 2 {
		return 0, 0, false
	}
	var sumX, sumY float64
	for _, p := range r.maxWindow {
		sumX += p.x
		sumY += p.y
	}
	n := float64(len(r.maxWindow))
	meanX, meanY := sumX/n, sumY/n
	var sxx, sxy float64
	for _, p := range r.maxWindow {
		dx := p.x - meanX
		dy := p.y - meanY
		sxx += dx * dx
		sxy += dx * dy
	}
	if sxx <= 1e-12 {
		return 0, meanY, true
	}
	slope = sxy / sxx
	intercept = meanY - slope*meanX
	return slope, intercept, true
}

// timerClient runs the SyncEx exchange against the phone's timer server and
// exposes the synced phone clock using the official MiPlayClockSync algorithm:
// burst of 5 samples (pick lowest RTT), then linear-regression drift fit.
type timerClient struct {
	addr   string
	logger *slog.Logger

	mu      sync.Mutex
	conn    *net.UDPConn
	seq     uint32
	burst   []timerSyncSample
	reg     linearRegression
	anchor  int64
	hasAnchor bool
	slope   float64
	intercept float64
	lastOK  time.Time
	bestRTT int64

	offsetUS atomic.Int64
	valid    atomic.Bool

	stopCh chan struct{}
}

func newTimerClient(addr string, logger *slog.Logger) *timerClient {
	if logger == nil {
		logger = slog.Default()
	}
	return &timerClient{addr: addr, logger: logger, stopCh: make(chan struct{})}
}

func (c *timerClient) start() {
	if c.addr == "" {
		return
	}
	go func() {
		ticker := time.NewTicker(200 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-c.stopCh:
				return
			case <-ticker.C:
				c.round()
			}
		}
	}()
}

func (c *timerClient) stop() {
	select {
	case <-c.stopCh:
	default:
		close(c.stopCh)
	}
	c.mu.Lock()
	if c.conn != nil {
		_ = c.conn.Close()
		c.conn = nil
	}
	c.mu.Unlock()
}

func (c *timerClient) ensureConn() (*net.UDPConn, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.conn != nil {
		return c.conn, nil
	}
	udpAddr, err := net.ResolveUDPAddr("udp", c.addr)
	if err != nil {
		return nil, err
	}
	conn, err := net.DialUDP("udp", nil, udpAddr)
	if err != nil {
		return nil, err
	}
	c.conn = conn
	return conn, nil
}

// round performs one SyncEx request/response exchange.
func (c *timerClient) round() {
	conn, err := c.ensureConn()
	if err != nil {
		return
	}
	c.mu.Lock()
	c.seq++
	seq := c.seq
	c.mu.Unlock()

	pkt := timerSyncPacket{}
	t1 := time.Now().UnixMicro()
	pkt.setT1(uint64(t1))
	pkt.setSeq(seq)
	if _, err := conn.Write(pkt.raw[:]); err != nil {
		return
	}
	if err := conn.SetReadDeadline(time.Now().Add(500 * time.Millisecond)); err != nil {
		return
	}
	buf := make([]byte, 64)
	n, err := conn.Read(buf)
	if err != nil || n < 0x24 {
		return
	}
	t4 := time.Now().UnixMicro()
	resp := timerSyncPacket{}
	copy(resp.raw[:], buf[:40])
	if resp.seq() != seq {
		return // stale response
	}
	sample := timerSyncSample{
		t1: t1, t2: int64(resp.t2()), t3: int64(resp.t3()), t4: t4,
	}
	rtt := sample.roundTripUs()
	if rtt < 0 {
		return
	}

	c.mu.Lock()
	c.burst = append(c.burst, sample)
	if len(c.burst) < 5 {
		c.mu.Unlock()
		return
	}
	best := c.burst[0]
	for _, s := range c.burst[1:] {
		if s.roundTripUs() < best.roundTripUs() {
			best = s
		}
	}
	c.burst = c.burst[:0]
	c.acceptBestLocked(best)
	c.lastOK = time.Now()
	off := c.offsetLocked(time.Now().UnixMicro())
	drift := c.slope * 1e6
	c.mu.Unlock()
	c.offsetUS.Store(off)
	c.valid.Store(true)
	_ = drift
}

func (c *timerClient) acceptBestLocked(best timerSyncSample) {
	if !c.hasAnchor {
		c.anchor = best.midpointUs()
		c.hasAnchor = true
		c.intercept = float64(best.offsetUs())
	}
	if rtt := best.roundTripUs(); rtt < c.bestRTT || c.bestRTT == 0 {
		c.bestRTT = rtt
	}
	x := float64(best.midpointUs() - c.anchor)
	c.reg.add(x, float64(best.offsetUs()))
	if slope, intercept, ok := c.reg.tryApproximateLine(); ok {
		c.slope = slope
		c.intercept = intercept
	}
}

// offsetLocked returns phone_clock - local_clock (µs) at local time localUs.
func (c *timerClient) offsetLocked(localUs int64) int64 {
	if !c.hasAnchor {
		return int64(c.intercept)
	}
	x := float64(localUs - c.anchor)
	return int64(c.intercept + c.slope*x)
}

// offset returns the current phone_clock - local_clock offset (µs), i.e. the
// synced phone clock for time.Now() minus time.Now().
func (c *timerClient) offset() (int64, bool) {
	if !c.valid.Load() {
		return 0, false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.offsetLocked(time.Now().UnixMicro()), true
}

// syncTime converts a local unix microsecond timestamp into the phone clock.
func (c *timerClient) syncTime(localUs int64) (int64, bool) {
	if !c.valid.Load() {
		return 0, false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return localUs + c.offsetLocked(localUs), true
}
