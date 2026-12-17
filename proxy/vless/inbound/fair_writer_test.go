package inbound

import (
	"context"
	"errors"
	"slices"
	"testing"

	"github.com/xtls/xray-core/common/buf"
)

type grantRecorder struct {
	sizes []int32
	data  []byte
	fail  bool
}

func (r *grantRecorder) WriteMultiBuffer(mb buf.MultiBuffer) error {
	defer buf.ReleaseMulti(mb)
	r.sizes = append(r.sizes, mb.Len())
	for _, b := range mb {
		r.data = append(r.data, b.Bytes()...)
	}
	if r.fail {
		return context.Canceled
	}
	return nil
}

func TestFairShareWriter(t *testing.T) {
	t.Run("oversized TCP read", func(t *testing.T) {
		r := new(grantRecorder)
		w := cappedWriter{Writer: r, ctx: t.Context(), user: "123", batch: buf.Size, padding: new(bool)}
		payload := make([]byte, 3*buf.Size+1)
		for i := range payload {
			payload[i] = byte(i)
		}
		if err := w.WriteMultiBuffer(buf.MultiBuffer{buf.FromBytes(payload)}); err != nil {
			t.Fatal(err)
		}
		if !slices.Equal(r.sizes, []int32{buf.Size, buf.Size, buf.Size, 1}) || !slices.Equal(r.data, payload) {
			t.Fatal("oversized TCP read did not preserve the bounded stream")
		}
	})
	for _, tc := range []struct {
		name          string
		batch         int
		padding, fail bool
		want          []int32
	}{
		{"stream", 4, false, false, []int32{4, 2}},
		{"framing", 4, true, false, []int32{6}},
		{"packet", 0, false, false, []int32{6}},
		{"write error", 4, false, true, []int32{4}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := new(grantRecorder)
			r.fail = tc.fail
			w := cappedWriter{Writer: r, ctx: t.Context(), user: "123", batch: tc.batch, padding: &tc.padding}
			var mb buf.MultiBuffer
			for _, text := range []string{"ab", "cd", "ef"} {
				b := buf.New()
				b.Write([]byte(text))
				mb = append(mb, b)
			}
			err := w.WriteMultiBuffer(mb)
			if (tc.fail && !errors.Is(err, context.Canceled)) || (!tc.fail && err != nil) || !slices.Equal(tc.want, r.sizes) {
				t.Fatalf("sizes %v, error %v", r.sizes, err)
			}
			if !tc.fail && string(r.data) != "abcdef" {
				t.Fatal("data changed")
			}
			for _, b := range mb {
				if b != nil {
					t.Fatal("buffer not released")
				}
			}
		})
	}
}
