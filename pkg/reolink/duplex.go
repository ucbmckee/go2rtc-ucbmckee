package reolink

import (
	"encoding/binary"
	"errors"
	"math/rand/v2"
	"strings"
	"sync/atomic"
	"time"

	"github.com/AlexxIT/go2rtc/pkg/aec"
	"github.com/AlexxIT/go2rtc/pkg/baichuan"
	"github.com/AlexxIT/go2rtc/pkg/core"
	"github.com/pion/rtp"
)

const (
	duplexRate    = 16000
	duplexStall   = 3 * time.Second
	duplexScratch = baichuan.MaxTalkReturnSamples + aec.Block - 1
)

var errDuplexUnsupported = errors.New("reolink: aec requires 16 kHz mixAudioStream talkback")

type duplex struct {
	receiver *core.Receiver
	session  atomic.Pointer[duplexSession]
	changed  chan struct{}
}

type duplexSession struct {
	returns    chan duplexBlock
	samples    atomic.Uint64
	started    time.Time
	lastReturn atomic.Int64 // Monotonic elapsed time since this session started.
}

type duplexBlock struct {
	baichuan.TalkReturn
	offset uint64
}

type duplexPCM struct {
	filter        *aec.Canceller
	mic, ref, out [duplexScratch]int16
	pending       int
	next          uint64
}

func (p *duplexPCM) process(block duplexBlock) ([]int16, uint64) {
	if p.filter == nil || block.offset != p.next {
		p.filter = aec.New(0)
		p.pending = 0
	}
	base := block.offset - uint64(p.pending)
	total := p.pending + copy(p.mic[p.pending:], block.Mic)
	copy(p.ref[p.pending:], block.Ref)
	p.next = block.offset + uint64(len(block.Mic))
	n := total / aec.Block * aec.Block
	output := p.out[:n]
	if n != 0 {
		// Equal, bounded whole-block slices satisfy the canceller's contract.
		_ = p.filter.Process(p.mic[:n], p.ref[:n], output)
	}
	p.pending = copy(p.mic[:], p.mic[n:total])
	copy(p.ref[:p.pending], p.ref[n:total])
	return output, base
}

func duplexCompatible(format baichuan.TalkFormat) bool {
	return strings.EqualFold(format.Mode, "mixAudioStream") && format.SampleRate == duplexRate
}

func newDuplex(p *Producer) *duplex {
	codec := &core.Codec{Name: core.CodecPCM, ClockRate: duplexRate, Channels: 1, PayloadType: core.PayloadTypeRAW}
	media := &core.Media{Kind: core.KindAudio, Direction: core.DirectionRecvonly, Codecs: []*core.Codec{codec}}
	receiver := core.NewReceiver(media, codec)
	p.Medias = append(p.Medias, media)
	p.Receivers = append(p.Receivers, receiver)
	return &duplex{receiver: receiver, changed: make(chan struct{}, 1)}
}

func (d *duplex) attach(talk talkSession) error {
	returning, ok := talk.(interface {
		OnReturn(func(baichuan.TalkReturn))
	})
	if !ok {
		return errDuplexUnsupported
	}
	session := &duplexSession{returns: make(chan duplexBlock, 4), started: time.Now()}
	d.session.Store(session)
	returning.OnReturn(func(r baichuan.TalkReturn) {
		n := len(r.Mic)
		if n == 0 || n > baichuan.MaxTalkReturnSamples || n != len(r.Ref) {
			return
		}
		session.lastReturn.Store(int64(time.Since(session.started)))
		offset := session.samples.Add(uint64(n)) - uint64(n)
		// Never wait on the camera reader. A dropped block retains its time slot.
		select {
		case session.returns <- duplexBlock{TalkReturn: r, offset: offset}:
		default:
		}
	})
	select {
	case d.changed <- struct{}{}:
	default:
	}
	return nil
}

func (d *duplex) start(b *backchannel) func() {
	done := make(chan struct{})
	go func() {
		defer close(done)
		d.run(b)
	}()
	return func() {
		// Interrupt setup and pacing before joining. The producer owns final talk cleanup.
		b.cancel()
		<-done
	}
}

func (d *duplex) run(b *backchannel) {
	tick := time.NewTicker(250 * time.Millisecond)
	defer tick.Stop()
	d.checkTalk(b)

	var active *duplexSession
	var returns <-chan duplexBlock
	var pcm duplexPCM
	var base uint64
	sequence, ssrc := uint16(rand.Uint32()), rand.Uint32()
	for b.ctx.Err() == nil {
		if session := d.session.Load(); session != active {
			active = session
			returns = nil
			if active != nil {
				returns = active.returns
				base = max(base+pcm.next, nowTimestamp(duplexRate))
				pcm.filter, pcm.pending, pcm.next = nil, 0, 0
			}
		}
		select {
		case <-b.ctx.Done():
			return
		case <-d.changed:
		case <-tick.C:
			d.checkTalk(b)
		case block := <-returns:
			if d.session.Load() != active || b.ctx.Err() != nil {
				continue
			}
			samples, offset := pcm.process(block)
			for len(samples) != 0 {
				n := min(len(samples), 512)
				payload := make([]byte, 2*n)
				for i, sample := range samples[:n] {
					binary.BigEndian.PutUint16(payload[2*i:], uint16(sample))
				}
				d.receiver.WriteRTP(&rtp.Packet{Header: rtp.Header{
					SequenceNumber: sequence, Timestamp: uint32(base + offset), SSRC: ssrc, Marker: true,
				}, Payload: payload})
				sequence++
				offset += uint64(n)
				samples = samples[n:]
			}
		}
	}
}

// Called with b.mu held, either between speaker blocks or by the idle watchdog.
func (d *duplex) checkReturn() error {
	if s := d.session.Load(); s != nil && time.Since(s.started)-time.Duration(s.lastReturn.Load()) >= duplexStall {
		return errors.New("reolink: aec microphone stopped")
	}
	return nil
}

func (d *duplex) checkTalk(b *backchannel) {
	if !b.mu.TryLock() {
		return // A paced write can hold the mutex. Keep draining the microphone.
	}
	defer b.mu.Unlock()
	if b.closed || b.ctx.Err() != nil {
		return
	}
	if b.talk == nil {
		if !time.Now().Before(b.retryAt) {
			if err := b.open(); err != nil && b.ctx.Err() == nil {
				b.failed(err)
			}
		}
	} else if err := d.checkReturn(); err != nil {
		b.failed(err)
	}
}
