package main

import (
	"context"
	"os"
	"path/filepath"

	s3 "pkg.termer.net/micro-s3"
)

func CreateBucketAndUploadFile(bucket, filePath string) error {
	client, err := s3.New(s3.Config{
		Endpoint:        os.Getenv("AWS_ENDPOINT"),
		Region:          os.Getenv("AWS_REGION"),
		AccessKeyId:     os.Getenv("AWS_ACCESS_KEY_ID"),
		SecretAccessKey: os.Getenv("AWS_SECRET_ACCESS_KEY"),
	})
	if err != nil {
		return err
	}

	ctx := context.Background()

	err = client.CreateBucket(ctx, bucket, nil)
	if err != nil {
		return err
	}

	res, err := client.UploadFile(
		ctx,
		bucket,
		filepath.Base(filePath),
		filePath,
		nil,
	)
	if err != nil {
		return err
	}

	println("ETag: " + res.ETag)

	return nil
}

func main() {
	if len(os.Args) < 3 {
		println("usage: example <bucket> /path/to/file")
		os.Exit(2)
	}

	err := CreateBucketAndUploadFile(os.Args[1], os.Args[2])
	if err != nil {
		panic(err)
	}
}
