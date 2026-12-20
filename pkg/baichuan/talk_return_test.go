package baichuan

import (
	"context"
	"encoding/binary"
	"testing"
	"testing/synctest"
	"time"
)

func talkReturnFixture() []byte {
	data := make([]byte, 64+4096)
	copy(data, "01dcH264")
	binary.LittleEndian.PutUint32(data[8:12], 4096)
	binary.LittleEndian.PutUint32(data[12:16], 40)
	binary.LittleEndian.PutUint16(data[64:], 0xfffe)
	binary.LittleEndian.PutUint16(data[64+2048:], 42)
	return data
}

func TestParseTalkReturn(t *testing.T) {
	data := talkReturnFixture()
	r, ok := parseTalkReturn(data)
	if !ok || len(r.Mic) != 1024 || len(r.Ref) != 1024 || r.Mic[0] != -2 || r.Ref[0] != 42 {
		t.Fatal("paired PCM samples did not decode")
	}
	clear(data)
	if r.Mic[0] != -2 || r.Ref[0] != 42 {
		t.Fatal("PCM samples alias the wire payload")
	}

	for _, test := range []struct {
		name string
		bad  func([]byte) []byte
	}{
		{"truncated header", func(p []byte) []byte { return p[:23] }},
		{"truncated samples", func(p []byte) []byte { return p[:len(p)-1] }},
		{"invalid magic", func(p []byte) []byte { p[0] = 'x'; return p }},
		{"extra bytes", func(p []byte) []byte { return append(p, 0) }},
		{"inner length", func(p []byte) []byte {
			binary.LittleEndian.PutUint32(p[12:16], ^uint32(0))
			return p
		}},
		{"sample length", func(p []byte) []byte {
			binary.LittleEndian.PutUint32(p[8:12], ^uint32(0)-3)
			return p
		}},
		{"PCM limit", func(p []byte) []byte {
			p = append(p[:64], make([]byte, 16388)...)
			binary.LittleEndian.PutUint32(p[8:12], 16388)
			return p
		}},
	} {
		t.Run(test.name, func(t *testing.T) {
			if _, ok := parseTalkReturn(test.bad(talkReturnFixture())); ok {
				t.Fatal("accepted malformed or oversized return")
			}
		})
	}
}

func TestTalkReturnDispatch(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cam := newTestCamera(t, "user", "password", nil)
		requireNoError(t, cam.peer.SetDeadline(time.Now().Add(time.Second)))
		ctx := context.Background()
		state := cipherState{mode: encryptionAES}
		state.setAESKey(deriveAESKey("nonce", cam.cfg.password))
		cam.client.cipherMu.Lock()
		cam.client.cipher = state
		cam.client.cipherMu.Unlock()
		first := &Talk{client: cam.client, channel: 1, format: TalkFormat{Mode: "mixAudioStream"}, closeDone: make(chan struct{})}
		second := &Talk{client: cam.client, channel: 2, format: TalkFormat{Mode: "mixAudioStream"}, closeDone: make(chan struct{})}
		var received []TalkReturn
		first.OnReturn(func(TalkReturn) { t.Error("delivered to former owner") })
		second.OnReturn(func(r TalkReturn) { received = append(received, r) })

		key, pending, err := cam.client.reserve(request{command: commandTalkData, channel: 2})
		requireNoError(t, err)
		defer cam.client.release(key, pending)
		ack := header{Command: commandTalkData, Channel: 2, Sequence: key.sequence, ResponseCode: 200}
		media := ack
		media.Sequence++
		body := testCrypt(state, 2, talkReturnFixture(), true)
		const encrypted = "<Extension><binaryData>1</binaryData><encryptLen>4160</encryptLen></Extension>"
		write := func(h header, data []byte) {
			requireNoError(t, writeTestFrame(cam.peer, h, []byte(encrypted), data, state, true))
		}
		write(ack, body)
		requireNoError(t, writeTestFrame(cam.peer, ack, nil, nil, state, false))
		wrong := media
		wrong.Channel = 1
		write(wrong, testCrypt(state, 1, talkReturnFixture(), true))
		rejected := media
		rejected.ResponseCode = 422
		write(rejected, body)
		write(media, body)
		synctest.Wait()
		if len(received) != 1 || received[0].Mic[0] != -2 || received[0].Ref[0] != 42 {
			t.Fatalf("encrypted return deliveries: %d", len(received))
		}
		select {
		case reply := <-pending.response:
			if reply.binary || len(reply.payload) != 0 {
				t.Fatal("media consumed the ACK reservation")
			}
		default:
			t.Fatal("missing ACK")
		}

		closeTalk := func(talk *Talk) {
			closed := make(chan error, 1)
			go func() { closed <- talk.Close(ctx) }()
			stop, err := readFrame(cam.peer, cam.cfg.Limits)
			requireNoError(t, err)
			if stop.header.Command != commandStopTalk || stop.header.Channel != talk.channel {
				t.Fatal("unexpected talk cleanup command")
			}
			requireNoError(t, writeTestReply(cam.peer, stop.header, 200, nil, nil, state, false))
			requireNoError(t, <-closed)
		}
		closeTalk(first)
		write(media, body)
		synctest.Wait()
		closeTalk(second)
		second.OnReturn(func(TalkReturn) { t.Error("registered a closed session") })
		write(media, body)
		synctest.Wait()
		if len(received) != 2 {
			t.Fatalf("close preserved %d deliveries, want 2", len(received))
		}
	})
}

func FuzzParseTalkReturn(f *testing.F) {
	f.Add(talkReturnFixture())
	f.Add([]byte{})
	f.Fuzz(func(t *testing.T, data []byte) {
		r, ok := parseTalkReturn(data)
		if ok && (len(r.Mic) == 0 || len(r.Mic) != len(r.Ref) || len(r.Mic) > 4096) {
			t.Fatal("invalid PCM plane sizes")
		}
	})
}
