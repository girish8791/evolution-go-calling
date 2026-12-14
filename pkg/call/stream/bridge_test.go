package call_stream

import (
	"io"
	"testing"

	"github.com/purpshell/meowcaller"
)

func testBridge() *bridge {
	return &bridge{
		incoming: make(chan []float32, 50),
		closed:   make(chan struct{}),
	}
}

func TestReadFrameReturnsSilenceWhenEmpty(t *testing.T) {
	b := testBridge()
	frame, err := b.ReadFrame()
	if err != nil {
		t.Fatalf("ReadFrame error = %v, want nil", err)
	}
	if len(frame) != meowcaller.FrameSamples {
		t.Fatalf("len(frame) = %d, want %d", len(frame), meowcaller.FrameSamples)
	}
	for i, s := range frame {
		if s != 0 {
			t.Fatalf("frame[%d] = %v, want silence", i, s)
		}
	}
}

func TestReadFrameDropsBacklog(t *testing.T) {
	b := testBridge()
	for i := 0; i < 20; i++ {
		f := make([]float32, meowcaller.FrameSamples)
		f[0] = float32(i)
		b.incoming <- f
	}
	frame, err := b.ReadFrame()
	if err != nil {
		t.Fatalf("ReadFrame error = %v", err)
	}
	// 20 queued, capped to maxQueuedFrames before reading: the oldest kept is #16.
	if want := float32(20 - maxQueuedFrames); frame[0] != want {
		t.Fatalf("frame marker = %v, want %v (oldest frames should be dropped)", frame[0], want)
	}
	if got := len(b.incoming); got != maxQueuedFrames-1 {
		t.Fatalf("queue length after read = %d, want %d", got, maxQueuedFrames-1)
	}
}

func TestReadFrameFitsFrameSize(t *testing.T) {
	b := testBridge()
	b.incoming <- []float32{0.5, 0.5}
	frame, _ := b.ReadFrame()
	if len(frame) != meowcaller.FrameSamples || frame[0] != 0.5 || frame[2] != 0 {
		t.Fatalf("short frame not padded to %d samples", meowcaller.FrameSamples)
	}
	b.incoming <- make([]float32, meowcaller.FrameSamples+100)
	frame, _ = b.ReadFrame()
	if len(frame) != meowcaller.FrameSamples {
		t.Fatalf("long frame not trimmed: len = %d", len(frame))
	}
}

func TestReadFrameEOFAfterClose(t *testing.T) {
	b := testBridge()
	b.incoming <- make([]float32, meowcaller.FrameSamples)
	close(b.closed)
	if _, err := b.ReadFrame(); err != io.EOF {
		t.Fatalf("ReadFrame after close error = %v, want io.EOF", err)
	}
}
