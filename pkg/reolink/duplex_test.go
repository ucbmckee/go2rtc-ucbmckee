package reolink

import (
	"bytes"
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/AlexxIT/go2rtc/pkg/baichuan"
	"github.com/AlexxIT/go2rtc/pkg/core"
	"github.com/pion/rtp"
)

type returningTalk struct {
	fakeTalk
	callback func(baichuan.TalkReturn)
}

func (t *returningTalk) OnReturn(fn func(baichuan.TalkReturn)) { t.callback = fn }

func TestDuplexPreviewFailureDuringSetup(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		format := baichuan.TalkFormat{Mode: "mixAudioStream", SampleRate: duplexRate, SamplesPerBlock: 1024}
		opener := &fakeProfileOpener{talk: &format}
		p, _ := dialFakeWith(t, opener, "reolink://test@camera/main?options=aec:true,refetch:false")
		defer p.Stop()
		input := opener.input(0)
		started := make(chan struct{})
		input.startTalk = func(ctx context.Context) (talkSession, error) {
			close(started)
			<-ctx.Done()
			return nil, ctx.Err()
		}
		done := startTestProducer(p)
		<-started
		fault := errors.New("preview loss")
		before := time.Now()
		input.results <- inputResult{err: fault}
		if err := <-done; !errors.Is(err, fault) || time.Since(before) >= baichuan.DefaultTimeout {
			t.Fatalf("preview failed during talk setup after %v: %v", time.Since(before), err)
		}
	})
}

func TestDuplexSpeechTail(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		format := baichuan.TalkFormat{Mode: "mixAudioStream", SampleRate: duplexRate, SamplesPerBlock: 1024}
		talk := &returningTalk{fakeTalk: fakeTalk{format: format, blocks: make(chan []byte, 2)}}
		b := newTestBackchannel(t, format, func(context.Context) (talkSession, error) { return talk, nil })
		b.duplex = newDuplex(b.producer)
		requireNoError(t, b.setCodec(&core.Codec{Name: core.CodecPCML, ClockRate: duplexRate, Channels: 1}))
		stop := b.duplex.start(b)
		defer stop()
		requireNoError(t, b.Write(b.ctx, bytes.Repeat([]byte{0, 8}, 320)))
		time.Sleep(talkTailWait)
		synctest.Wait()
		if len(talk.blocks) != 1 {
			t.Fatal("partial speech did not flush at the tail deadline")
		}
		for range 3 {
			time.Sleep(2 * time.Second)
			talk.callback(baichuan.TalkReturn{Mic: []int16{1}, Ref: []int16{1}})
			synctest.Wait()
		}
		if len(talk.blocks) != 1 || talk.closes != 0 {
			t.Fatal("speaker inactivity repeated the tail or closed an active call")
		}
	})
}

func TestDuplexWatchdogDuringSpeech(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		format := baichuan.TalkFormat{Mode: "mixAudioStream", SampleRate: duplexRate, SamplesPerBlock: 1024}
		talk := &returningTalk{fakeTalk: fakeTalk{format: format, writeFn: func(context.Context, []byte) error { return nil }}}
		b := newTestBackchannel(t, format, func(context.Context) (talkSession, error) { return talk, nil })
		b.duplex = newDuplex(b.producer)
		requireNoError(t, b.setCodec(&core.Codec{Name: core.CodecPCML, ClockRate: duplexRate, Channels: 1}))
		stop := b.duplex.start(b)
		defer stop()
		synctest.Wait()

		// Each Write holds the lock across two seconds of paced speaker blocks.
		packet := bytes.Repeat([]byte{0, 8}, maxTalkPacketSamples)
		requireNoError(t, b.Write(t.Context(), packet))
		last := time.Now()
		talk.callback(baichuan.TalkReturn{Mic: []int16{1}, Ref: []int16{1}})
		requireNoError(t, b.Write(t.Context(), packet))
		err := b.Write(t.Context(), packet)
		elapsed := time.Since(last)
		if err == nil || talk.closes != 1 || elapsed < duplexStall || elapsed > duplexStall+64*time.Millisecond {
			t.Fatalf("watchdog after %v, closes %d, error %v", elapsed, talk.closes, err)
		}
	})
}

func TestDuplexOption(t *testing.T) {
	const source = "reolink://test@camera/main"
	c, err := parseURL(source + "?options=aec:true")
	if err != nil || !c.aec || !c.talkSocket || !c.suppressAudio || c.talkRate != duplexRate {
		t.Fatalf("unexpected call source: %+v, %v", c, err)
	}
	for _, query := range []string{
		"backchannel=0&options=aec:true", "transport=uid&options=aec:true",
		"options=aec:true,talksocket:false", "options=aec:true,sharedtcp:0",
		"options=aec:true,talkrate:8000", "audio=0&options=aec:true",
	} {
		if _, err := parseURL(source + "?" + query); err == nil {
			t.Errorf("accepted incompatible %s", query)
		}
	}
}

func TestDuplexCallLifecycle(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		format := baichuan.TalkFormat{Mode: "mixAudioStream", SampleRate: duplexRate, SamplesPerBlock: 1024}
		var sessions []*returningTalk
		b := newTestBackchannel(t, format, func(context.Context) (talkSession, error) {
			talk := &returningTalk{fakeTalk: fakeTalk{format: format}}
			sessions = append(sessions, talk)
			return talk, nil
		})
		d := newDuplex(b.producer)
		b.duplex = d
		check := func(count, closed int) *returningTalk {
			t.Helper()
			b.mu.Lock()
			defer b.mu.Unlock()
			if len(sessions) != count || sessions[count-1].closes != closed || b.idle != nil {
				t.Fatalf("want %d sessions and %d closes on the last session, got %d sessions", count, closed, len(sessions))
			}
			return sessions[count-1]
		}
		sender := core.NewSender(d.receiver.Media, d.receiver.Codec)
		packets := make(chan *rtp.Packet, 4)
		sender.Handler = func(packet *rtp.Packet) { packets <- packet }
		sender.HandleRTP(d.receiver)
		defer sender.Close()

		stop := d.start(b)
		defer stop()
		synctest.Wait()
		talk := check(1, 0)
		if talk.callback == nil {
			t.Fatal("call did not open and attach its microphone before speaker input")
		}
		mic, ref := make([]int16, 2048), make([]int16, 2048)
		talk.callback(baichuan.TalkReturn{Mic: mic[:640], Ref: ref[:640]})
		synctest.Wait()
		first := <-packets
		talk.callback(baichuan.TalkReturn{Mic: mic[:384], Ref: ref[:384]})
		second := <-packets
		if len(first.Payload) != 1024 || len(second.Payload) != 1024 ||
			second.Timestamp-first.Timestamp != 512 || second.SequenceNumber-first.SequenceNumber != 1 {
			t.Fatal("call audio output lost its sample cadence")
		}
		talk.callback(baichuan.TalkReturn{Mic: mic, Ref: ref})
		for range 4 {
			packet := <-packets
			if len(packet.Payload) != 1024 || packet.Timestamp-second.Timestamp != 512 {
				t.Fatal("2,048-sample camera return did not produce contiguous audio")
			}
			second = packet
		}
		time.Sleep(duplexStall + 500*time.Millisecond)
		synctest.Wait()
		check(1, 1)
		time.Sleep(talkRetryDelay)
		synctest.Wait()
		closeErr := errors.New("speaker close failed")
		check(2, 0).closeFn = func() error { return closeErr }
		stop()
		if err := b.producer.closeTalk(); !errors.Is(err, closeErr) {
			t.Fatalf("producer lost speaker cleanup error: %v", err)
		}
		check(2, 1)
		if d.session.Load() != nil {
			t.Fatal("stopping the call did not release the speaker")
		}
	})
}
