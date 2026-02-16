// Demo program that shows the S3 queue in action with concurrent consumers.
// Run a local MinIO instance first:
//
//	docker run -p 9000:9000 -p 9001:9001 minio/minio server /data --console-address ":9001"
//
// Then:
//
//	go run ./cmd/demo
package main

import (
	"context"
	"fmt"
	"log"
	"sync"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"

	s3queue "github.com/devesh-shetty/s3-queue"
)

func main() {
	ctx := context.Background()

	// -- Set up the S3 client pointing at local MinIO --
	cfg, err := config.LoadDefaultConfig(ctx,
		config.WithCredentialsProvider(credentials.NewStaticCredentialsProvider(
			"minioadmin", "minioadmin", "",
		)),
		config.WithRegion("us-east-1"),
	)
	if err != nil {
		log.Fatalf("loading config: %v", err)
	}

	client := s3.NewFromConfig(cfg, func(o *s3.Options) {
		o.BaseEndpoint = aws.String("http://localhost:9000")
		o.UsePathStyle = true
	})

	// -- Create bucket if it doesn't exist --
	bucket := "s3-queue-demo"
	_, err = client.CreateBucket(ctx, &s3.CreateBucketInput{
		Bucket: aws.String(bucket),
	})
	if err != nil {
		// Ignore "already exists" -- we just want the bucket to be there.
		log.Printf("create bucket (may already exist): %v", err)
	}

	// -- Create the queue with a unique prefix per run --
	// This avoids collisions with claimed/ tombstones from previous runs.
	prefix := fmt.Sprintf("demo-%d", time.Now().UnixNano())
	q := s3queue.New(client, bucket, prefix)

	fmt.Println("=== S3 Queue Demo ===")
	fmt.Println()

	// -- Enqueue 5 jobs --
	jobs := []struct {
		id      string
		payload string
	}{
		{"job-001", "index document batch 1"},
		{"job-002", "index document batch 2"},
		{"job-003", "index document batch 3"},
		{"job-004", "resize images for catalog"},
		{"job-005", "send notification emails"},
	}

	for _, job := range jobs {
		if err := q.Enqueue(ctx, job.id, []byte(job.payload)); err != nil {
			log.Fatalf("enqueue %s: %v", job.id, err)
		}
		fmt.Printf("Enqueued: %s (payload: %q)\n", job.id, job.payload)
		time.Sleep(5 * time.Millisecond) // small gap for distinct timestamps
	}

	fmt.Println()
	fmt.Println("Starting 3 consumers...")
	fmt.Println()

	// -- Spawn 3 concurrent consumers --
	var wg sync.WaitGroup
	var mu sync.Mutex
	var done []string

	for i := 1; i <= 3; i++ {
		wg.Add(1)
		go func(workerID string) {
			defer wg.Done()

			for {
				msg, err := q.Dequeue(ctx, workerID)
				if err != nil {
					log.Printf("[%s] error: %v", workerID, err)
					return
				}
				if msg == nil {
					// Nothing left to process.
					return
				}

				fmt.Printf("[%s] Claimed %s (payload: %q)\n", workerID, msg.ID, string(msg.Payload))

				// Simulate some work.
				time.Sleep(50 * time.Millisecond)

				// Acknowledge completion.
				if err := q.Ack(ctx, msg.Key); err != nil {
					log.Printf("[%s] ack error: %v", workerID, err)
					return
				}
				fmt.Printf("[%s] Acked  %s\n", workerID, msg.ID)

				mu.Lock()
				done = append(done, msg.ID)
				mu.Unlock()
			}
		}(fmt.Sprintf("consumer-%d", i))
	}

	wg.Wait()

	fmt.Println()
	fmt.Printf("All %d messages processed.\n", len(done))

	// -- List done markers to confirm --
	resp, err := client.ListObjectsV2(ctx, &s3.ListObjectsV2Input{
		Bucket: aws.String(bucket),
		Prefix: aws.String(prefix + "/done/"),
	})
	if err != nil {
		log.Fatalf("listing done: %v", err)
	}

	donePrefix := prefix + "/done/"
	fmt.Print("Done: [")
	for i, obj := range resp.Contents {
		if i > 0 {
			fmt.Print(", ")
		}
		// Extract just the message ID from the key.
		key := aws.ToString(obj.Key)
		fmt.Print(key[len(donePrefix):])
	}
	fmt.Println("]")
}
