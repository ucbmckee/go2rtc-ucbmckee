package baichuan

import (
	"encoding/binary"
	"strings"
)

// MaxTalkReturnSamples bounds either PCM plane in one command 202 return.
const MaxTalkReturnSamples = 4096

// TalkReturn holds the microphone and speaker reference from one camera block.
type TalkReturn struct {
	Mic, Ref []int16
}

type talkReturnHandler struct {
	owner *Talk
	f     func(TalkReturn)
}

// OnReturn registers a mixAudioStream callback, or clears it when f is nil.
// The reader calls f synchronously. It must not block and owns the sample slices.
// An in-flight callback can finish after registration is cleared.
func (t *Talk) OnReturn(f func(TalkReturn)) {
	t.returnMu.Lock()
	defer t.returnMu.Unlock()
	if t.closed.Load() || !strings.EqualFold(t.format.Mode, "mixAudioStream") {
		return
	}
	if f == nil {
		t.clearReturn()
		return
	}
	t.client.talkReturn.Store(&talkReturnHandler{owner: t, f: f})
}

func (t *Talk) clearReturn() {
	slot := &t.client.talkReturn
	if h := slot.Load(); h != nil && h.owner == t {
		slot.CompareAndSwap(h, nil)
	}
}

func (c *Client) deliverTalkReturn(msg message) {
	h := c.talkReturn.Load()
	if h == nil || msg.header.Channel != h.owner.channel || responseError(msg.header) != nil {
		return
	}
	if r, ok := parseTalkReturn(msg.payload); ok && c.talkReturn.Load() == h {
		h.f(r)
	}
}

// Command 202 wraps two planar PCM tracks in the 01dcH264 envelope.
// Wire layout verified by Martijn (eeee1972) and on E340 and TrackFlex cameras.
func parseTalkReturn(p []byte) (TalkReturn, bool) {
	const headerSize = 24
	if len(p) < headerSize || string(p[:8]) != "01dcH264" {
		return TalkReturn{}, false
	}
	size := binary.LittleEndian.Uint32(p[8:12])
	inner := binary.LittleEndian.Uint32(p[12:16])
	if inner > uint32(len(p)-headerSize) || size == 0 || size%4 != 0 || size > MaxTalkReturnSamples*4 {
		return TalkReturn{}, false
	}
	data := p[headerSize+int(inner):]
	if uint32(len(data)) != size {
		return TalkReturn{}, false
	}
	n := len(data) / 4
	samples := make([]int16, n*2)
	for i := range samples {
		samples[i] = int16(binary.LittleEndian.Uint16(data[2*i:]))
	}
	return TalkReturn{Mic: samples[:n:n], Ref: samples[n:]}, true
}
