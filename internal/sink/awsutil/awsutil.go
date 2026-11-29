// Package awsutil holds what the AWS sinks share: loading credentials from the
// default chain, message size and group id rules, and error classification.
package awsutil

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/smithy-go"

	"github.com/tomiwa-a/mirror/internal/sink"
)

const MaxMessageBytes = 256 * 1024

// Load uses the default credential chain (environment, shared config, IAM
// role), so credentials never need to appear in Mirror's config. endpoint
// overrides the service URL, for LocalStack and other emulators.
func Load(ctx context.Context, region, endpoint string) (aws.Config, error) {
	var opts []func(*config.LoadOptions) error
	if region != "" {
		opts = append(opts, config.WithRegion(region))
	}
	cfg, err := config.LoadDefaultConfig(ctx, opts...)
	if err != nil {
		return cfg, fmt.Errorf("aws config: %w", err)
	}
	if cfg.Region == "" {
		return cfg, errors.New("no AWS region: set region in the sink config or AWS_REGION")
	}
	if endpoint != "" {
		cfg.BaseEndpoint = aws.String(endpoint)
	}
	return cfg, nil
}

func FIFO(name string) bool { return strings.HasSuffix(name, ".fifo") }

// GroupID hashes keys over the 128-character limit; equal keys stay in one group.
func GroupID(key string) string {
	if len(key) <= 128 {
		return key
	}
	sum := sha256.Sum256([]byte(key))
	return hex.EncodeToString(sum[:])
}

// Classify marks unfixable errors (bad request, missing resource, refused
// credentials) permanent. Throttling and outages stay retryable.
func Classify(err error) error {
	if err == nil {
		return nil
	}
	var api smithy.APIError
	if errors.As(err, &api) {
		switch api.ErrorCode() {
		case "InvalidParameter", "InvalidParameterValue", "InvalidMessageContents", "MissingParameter",
			"ValidationError", "NotFound", "NotFoundException", "QueueDoesNotExist",
			"AWS.SimpleQueueService.NonExistentQueue", "AccessDenied", "AccessDeniedException",
			"AuthorizationError", "InvalidClientTokenId", "UnrecognizedClientException",
			"SignatureDoesNotMatch", "InvalidSecurity":
			return sink.Permanent(err)
		}
	}
	return err
}

func TooLarge(size int) error {
	if size > MaxMessageBytes {
		return sink.Permanent(fmt.Errorf("message is %d bytes, over the %d byte limit", size, MaxMessageBytes))
	}
	return nil
}
