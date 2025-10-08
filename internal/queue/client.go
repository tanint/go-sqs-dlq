package queue

import (
	"context"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	appConfig "github.com/tanint/go-sqs-dlq/internal/config"
)

// Client wraps SQS client with configuration
type Client struct {
	sqs      *sqs.Client
	queueURL string
	dlqURL   string
	config   *appConfig.Config
}

// NewClient creates a new SQS client
func NewClient(ctx context.Context, cfg *appConfig.Config) (*Client, error) {
	// Create custom endpoint resolver for LocalStack
	customResolver := aws.EndpointResolverWithOptionsFunc(
		func(service, region string, options ...interface{}) (aws.Endpoint, error) {
			if cfg.AWS.Endpoint != "" {
				return aws.Endpoint{
					URL:           cfg.AWS.Endpoint,
					SigningRegion: cfg.AWS.Region,
				}, nil
			}
			// Return default resolver
			return aws.Endpoint{}, &aws.EndpointNotFoundError{}
		},
	)

	// Load AWS config
	awsCfg, err := config.LoadDefaultConfig(ctx,
		config.WithRegion(cfg.AWS.Region),
		config.WithEndpointResolverWithOptions(customResolver),
		config.WithCredentialsProvider(
			credentials.NewStaticCredentialsProvider(
				cfg.AWS.AccessKeyID,
				cfg.AWS.SecretAccessKey,
				"",
			),
		),
	)
	if err != nil {
		return nil, err
	}

	// Create SQS client
	sqsClient := sqs.NewFromConfig(awsCfg)

	return &Client{
		sqs:      sqsClient,
		queueURL: cfg.SQS.QueueURL,
		dlqURL:   cfg.SQS.DLQURL,
		config:   cfg,
	}, nil
}

// GetSQSClient returns the underlying SQS client
func (c *Client) GetSQSClient() *sqs.Client {
	return c.sqs
}

// GetQueueURL returns the main queue URL
func (c *Client) GetQueueURL() string {
	return c.queueURL
}

// GetDLQURL returns the DLQ URL
func (c *Client) GetDLQURL() string {
	return c.dlqURL
}

// GetConfig returns the application config
func (c *Client) GetConfig() *appConfig.Config {
	return c.config
}
