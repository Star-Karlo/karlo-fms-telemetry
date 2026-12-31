package archive

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/fnv"
	"io"
	"math"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/parquet-go/parquet-go"
	"golang.org/x/sync/errgroup"
)

// Rewriter re-lays archived days from one S3 folder into another.
type Rewriter struct {
	client                     *s3.Client
	bucket, src, dstBucket, to string
}

// RewriteResult reports one day.
type RewriteResult struct {
	Outcome           string // "rewritten", "already there" or "no data"
	Files, Rows       int
	BytesIn, BytesOut int64
}

func NewRewriter(ctx context.Context, bucket, src, dstBucket, dst string) (*Rewriter, error) {
	cfg, err := config.LoadDefaultConfig(ctx)
	if err != nil {
		return nil, fmt.Errorf("aws config: %w", err)
	}
	return &Rewriter{client: s3.NewFromConfig(cfg), bucket: bucket, src: src, dstBucket: dstBucket, to: dst}, nil
}

// Day rewrites one day. The new file is read back and compared with the source
// before it is uploaded, so a day in the destination is a checked day.
func (r *Rewriter) Day(ctx context.Context, day time.Time) (RewriteResult, error) {
	part := "/date=" + day.Format(time.DateOnly) + "/"
	done, err := r.list(ctx, r.dstBucket, r.to+part)
	if err != nil {
		return RewriteResult{}, err
	}
	if len(done) > 0 {
		return RewriteResult{Outcome: "already there"}, nil
	}
	objs, err := r.list(ctx, r.bucket, r.src+part)
	if err != nil {
		return RewriteResult{}, err
	}
	if len(objs) == 0 {
		return RewriteResult{Outcome: "no data"}, nil
	}

	dir, err := os.MkdirTemp("", "rewrite-")
	if err != nil {
		return RewriteResult{}, err
	}
	defer os.RemoveAll(dir)

	res := RewriteResult{Outcome: "rewritten", Files: len(objs)}
	paths := make([]string, len(objs))
	g, gctx := errgroup.WithContext(ctx)
	g.SetLimit(16) // older days are thousands of small files
	for i, o := range objs {
		res.BytesIn += *o.Size
		paths[i] = filepath.Join(dir, fmt.Sprintf("in-%d.parquet", i))
		g.Go(func() error { return r.download(gctx, *o.Key, paths[i]) })
	}
	if err := g.Wait(); err != nil {
		return RewriteResult{}, err
	}

	out := filepath.Join(dir, "out.parquet")
	if res.Rows, err = relay(paths, out); err != nil {
		return RewriteResult{}, err
	}
	st, err := os.Stat(out)
	if err != nil {
		return RewriteResult{}, err
	}
	res.BytesOut = st.Size()
	return res, UploadFile(ctx, r.dstBucket, r.to+part+"part.parquet", out, types.StorageClassIntelligentTiering)
}

func (r *Rewriter) list(ctx context.Context, bucket, prefix string) ([]types.Object, error) {
	var out []types.Object
	p := s3.NewListObjectsV2Paginator(r.client, &s3.ListObjectsV2Input{Bucket: &bucket, Prefix: &prefix})
	for p.HasMorePages() {
		page, err := p.NextPage(ctx)
		if err != nil {
			return nil, fmt.Errorf("list s3://%s/%s: %w", bucket, prefix, err)
		}
		for _, o := range page.Contents {
			if strings.HasSuffix(*o.Key, ".parquet") {
				out = append(out, o)
			} else if *o.Size > 0 {
				return nil, fmt.Errorf("unexpected object s3://%s/%s: Athena would read it, this would not", bucket, *o.Key)
			}
		}
	}
	return out, nil
}

func (r *Rewriter) download(ctx context.Context, key, path string) error {
	obj, err := r.client.GetObject(ctx, &s3.GetObjectInput{Bucket: &r.bucket, Key: &key})
	if err != nil {
		return fmt.Errorf("get %s: %w", key, err)
	}
	defer obj.Body.Close()
	f, err := os.Create(path)
	if err != nil {
		return err
	}
	if _, err := io.Copy(f, obj.Body); err != nil {
		f.Close()
		return fmt.Errorf("get %s: %w", key, err)
	}
	return f.Close()
}

// relay writes the rows of the in files to one file at out in the current
// layout, then reads it back and fails unless it holds exactly the same rows.
func relay(in []string, out string) (int, error) {
	var rows []Row
	var want digest
	for _, p := range in {
		if err := readRows(p, func(rs []Row) {
			for i := range rs {
				want.add(&rs[i])
			}
			rows = append(rows, rs...)
		}); err != nil {
			return 0, fmt.Errorf("read %s: %w", filepath.Base(p), err)
		}
	}
	if err := WriteParquet(rows, out); err != nil {
		return 0, err
	}
	rows = nil

	var got digest
	if err := readRows(out, func(rs []Row) {
		for i := range rs {
			got.add(&rs[i])
		}
	}); err != nil {
		return 0, fmt.Errorf("read back: %w", err)
	}
	if got != want {
		return 0, fmt.Errorf("the new file does not hold the same rows: %d in, %d out", want.rows, got.rows)
	}
	return want.rows, nil
}

func readRows(path string, each func([]Row)) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()
	st, err := f.Stat()
	if err != nil {
		return err
	}
	pf, err := parquet.OpenFile(f, st.Size())
	if err != nil {
		return err
	}
	r := parquet.NewGenericReader[Row](pf)
	defer r.Close()
	for {
		// A fresh buffer each time: the rows kept point into it.
		buf := make([]Row, 4096)
		n, err := r.Read(buf)
		each(buf[:n])
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return err
		}
	}
}

// digest identifies a set of rows whatever their order: the row count and the
// sum of each row's hash. Repeated rows count each time.
type digest struct {
	rows int
	sum  uint64
}

func (d *digest) add(r *Row) {
	h := fnv.New64a()
	var b [9]byte
	num := func(null bool, v uint64) {
		b[0] = 1
		if null {
			b[0], v = 0, 0
		}
		binary.LittleEndian.PutUint64(b[1:], v)
		h.Write(b[:])
	}
	float := func(p *float64) {
		if p == nil {
			num(true, 0)
			return
		}
		num(false, math.Float64bits(*p))
	}
	num(false, uint64(r.TimeMs))
	if r.ReceivedMs == nil {
		num(true, 0)
	} else {
		num(false, uint64(*r.ReceivedMs))
	}
	for _, p := range []*float64{r.Lat, r.Lon, r.Bearing, r.Speed} {
		float(p)
	}
	switch {
	case r.Ignition == nil:
		num(true, 0)
	case *r.Ignition:
		num(false, 1)
	default:
		num(false, 0)
	}
	for _, s := range []string{r.IMEI, r.Kecamatan, r.Kelurahan, r.Kabupaten, r.Kota, r.Provinsi, r.Jalan, r.Metadata} {
		num(false, uint64(len(s)))
		io.WriteString(h, s)
	}
	d.rows++
	d.sum += h.Sum64()
}
