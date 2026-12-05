package speedtest

// Byte-count windows of the download and upload tests (ant fork).
//
// LibreSpeed reports one average per direction. To see how the rate moved
// during a test, every HTTP body read (download) or written (upload) through
// http.DefaultClient is counted while a direction is being recorded, summed
// over all streams, and the elapsed time is noted each time the total passes
// a multiple of the window size. The raw times are reported; rates, warm-up
// cuts and statistics are left to the analysis.

import (
	"context"
	"io"
	"net"
	"net/http"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	clientTypes "github.com/inonius/v3cli/api/client"
)

const (
	dirNone int32 = iota
	dirDownload
	dirUpload
)

type windowRecorder struct {
	window int64

	mu      sync.Mutex
	dir     atomic.Int32
	session atomic.Int64
	start   time.Time
	total   atomic.Int64
	next    atomic.Int64
	times   []int64
}

var recorder = &windowRecorder{}

// SetWindowBytes sets the window size; 0 turns recording off.
func SetWindowBytes(n int64) { recorder.window = n }

func (r *windowRecorder) begin(dir int32) {
	if r.window <= 0 {
		return
	}
	r.mu.Lock()
	r.session.Add(1)
	r.start = time.Now()
	r.total.Store(0)
	r.next.Store(r.window)
	r.times = r.times[:0]
	r.dir.Store(dir)
	r.mu.Unlock()
}

func (r *windowRecorder) end() *clientTypes.Window {
	if r.window <= 0 {
		return nil
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.dir.Store(dirNone)
	r.session.Add(1)
	t := append([]int64(nil), r.times...)
	// streams append concurrently; a boundary crossed by two reads at once
	// can be noted out of order
	sort.Slice(t, func(i, j int) bool { return t[i] < t[j] })
	return &clientTypes.Window{
		StartUnixUs: r.start.UnixMicro(),
		DurationUs:  time.Since(r.start).Microseconds(),
		TotalBytes:  r.total.Load(),
		TimesUs:     t,
	}
}

func (r *windowRecorder) add(session int64, n int) {
	if n <= 0 || r.session.Load() != session {
		return
	}
	total := r.total.Add(int64(n))
	for {
		nb := r.next.Load()
		if total < nb {
			return
		}
		if r.next.CompareAndSwap(nb, nb+r.window) {
			r.mu.Lock()
			if r.session.Load() == session {
				r.times = append(r.times, time.Since(r.start).Microseconds())
			}
			r.mu.Unlock()
		}
	}
}

type countingBody struct {
	io.ReadCloser
	session int64
}

func (b *countingBody) Read(p []byte) (int, error) {
	n, err := b.ReadCloser.Read(p)
	recorder.add(b.session, n)
	return n, err
}

// recordingTransport counts the response bodies while the download is
// recorded and the request bodies while the upload is.
type recordingTransport struct{ base http.RoundTripper }

func (t recordingTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	dir, session := recorder.dir.Load(), recorder.session.Load()
	if dir == dirUpload && req.Body != nil {
		req = req.Clone(req.Context())
		req.Body = &countingBody{req.Body, session}
	}
	resp, err := t.base.RoundTrip(req)
	if err == nil && dir == dirDownload && resp.Body != nil {
		resp.Body = &countingBody{resp.Body, session}
	}
	return resp, err
}

// The upload is counted when the client hands the bytes to the socket, so
// a window can fill from the send buffer (several MB per socket with Linux
// auto-tuning) instead of the network. TCP_NOTSENT_LOWAT on every speedtest
// socket keeps the unsent part small: a write then waits until the kernel
// has sent the data, while the data in flight (and so the throughput) is not
// limited. The error left is notSentLowat plus the data in flight.
var notSentLowat int

// SetNotSentLowat sets TCP_NOTSENT_LOWAT for the speedtest sockets; 0: off.
func SetNotSentLowat(n int) { notSentLowat = n }

func withNotSentLowat(t *http.Transport) {
	if notSentLowat <= 0 {
		return
	}
	dial := t.DialContext
	if dial == nil {
		dial = (&net.Dialer{}).DialContext
	}
	n := notSentLowat
	t.DialContext = func(ctx context.Context, network, addr string) (net.Conn, error) {
		c, err := dial(ctx, network, addr)
		if err == nil {
			if e := setNotSentLowat(c, n); e != nil {
				c.Close()
				return nil, e
			}
		}
		return c, err
	}
}

func newRecordingTransport(base http.RoundTripper) http.RoundTripper {
	if recorder.window <= 0 {
		return base
	}
	return recordingTransport{base}
}
