package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"os"
	"strings"
	"time"

	"github.com/karlo/fms/internal/archive"
)

// rewrite re-lays archived days in the layout WriteParquet uses now:
//
//	archiver rewrite -from 2026-10-01 -to 2026-12-23 -dst telemetry_by_truck
//
// It only ever reads the source and writes to a different folder: the bucket
// has no versioning, so a day overwritten in place could not be recovered. A
// day already in the destination is skipped, so a stopped run can be repeated.
// Run it in ap-southeast-1, beside the bucket; from Jakarta every byte read is
// billed as cross-region transfer.
func rewrite(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("rewrite", flag.ContinueOnError)
	from := fs.String("from", "", "first day, YYYY-MM-DD")
	to := fs.String("to", "", "last day, YYYY-MM-DD")
	bucket := fs.String("bucket", os.Getenv("S3_BUCKET"), "source bucket")
	src := fs.String("src", "telemetry", "source folder")
	dstBucket := fs.String("dst-bucket", "", "destination bucket (default: the source bucket)")
	dst := fs.String("dst", "", "destination folder")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *dstBucket == "" {
		*dstBucket = *bucket
	}
	s, d := strings.Trim(*src, "/"), strings.Trim(*dst, "/")
	if *bucket == "" || s == "" || d == "" {
		return errors.New("-bucket, -src and -dst are required")
	}
	if *bucket == *dstBucket && s == d {
		return errors.New("-dst must differ from -src: the source is never overwritten")
	}
	first, err := time.Parse(time.DateOnly, *from)
	if err != nil {
		return fmt.Errorf("-from: %w", err)
	}
	last, err := time.Parse(time.DateOnly, *to)
	if err != nil {
		return fmt.Errorf("-to: %w", err)
	}
	if last.Before(first) {
		return errors.New("-to is before -from")
	}

	rw, err := archive.NewRewriter(ctx, *bucket, s, *dstBucket, d)
	if err != nil {
		return err
	}
	for day := first; !day.After(last); day = day.AddDate(0, 0, 1) {
		r, err := rw.Day(ctx, day)
		if err != nil {
			return fmt.Errorf("%s: %w", day.Format(time.DateOnly), err)
		}
		log.Printf("%s %s: %d files, %d rows, %.1f MB -> %.1f MB",
			day.Format(time.DateOnly), r.Outcome, r.Files, r.Rows, float64(r.BytesIn)/1e6, float64(r.BytesOut)/1e6)
	}
	return nil
}
