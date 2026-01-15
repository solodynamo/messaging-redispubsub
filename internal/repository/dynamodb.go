package repository

import (
	"context"
	"errors"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/feature/dynamodb/attributevalue"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/example/redis-pubsub/internal/models"
	"github.com/google/uuid"
)

const (
	messagesTable = "messages"
)

// MessageRepository handles message persistence in DynamoDB
type MessageRepository struct {
	client *dynamodb.Client
}

// NewMessageRepository creates a new MessageRepository
func NewMessageRepository(endpoint string) (*MessageRepository, error) {
	cfg, err := config.LoadDefaultConfig(context.TODO(),
		config.WithRegion("us-east-1"),
		config.WithCredentialsProvider(credentials.NewStaticCredentialsProvider("dummy", "dummy", "")),
	)
	if err != nil {
		return nil, err
	}

	client := dynamodb.NewFromConfig(cfg, func(o *dynamodb.Options) {
		o.BaseEndpoint = aws.String(endpoint)
	})

	return &MessageRepository{client: client}, nil
}

// CreateTable creates the messages table if it doesn't exist
func (r *MessageRepository) CreateTable(ctx context.Context) error {
	_, err := r.client.CreateTable(ctx, &dynamodb.CreateTableInput{
		TableName: aws.String(messagesTable),
		KeySchema: []types.KeySchemaElement{
			{
				AttributeName: aws.String("channel_id"),
				KeyType:       types.KeyTypeHash,
			},
			{
				AttributeName: aws.String("timestamp"),
				KeyType:       types.KeyTypeRange,
			},
		},
		AttributeDefinitions: []types.AttributeDefinition{
			{
				AttributeName: aws.String("channel_id"),
				AttributeType: types.ScalarAttributeTypeS,
			},
			{
				AttributeName: aws.String("timestamp"),
				AttributeType: types.ScalarAttributeTypeS,
			},
		},
		BillingMode: types.BillingModePayPerRequest,
	})

	if err != nil {
		// Ignore if table already exists
		var resourceInUse *types.ResourceInUseException
		if !errors.As(err, &resourceInUse) {
			return err
		}
	}
	return nil
}

// SaveMessage saves a message to DynamoDB
func (r *MessageRepository) SaveMessage(ctx context.Context, req models.SendMessageRequest) (*models.Message, error) {
	msg := &models.Message{
		ID:        uuid.New().String(),
		ChannelID: req.ChannelID,
		SenderID:  req.SenderID,
		Content:   req.Content,
		Timestamp: time.Now().UTC(),
	}

	item, err := attributevalue.MarshalMap(msg)
	if err != nil {
		return nil, err
	}

	_, err = r.client.PutItem(ctx, &dynamodb.PutItemInput{
		TableName: aws.String(messagesTable),
		Item:      item,
	})
	if err != nil {
		return nil, err
	}

	return msg, nil
}

// GetMessages retrieves messages for a channel
func (r *MessageRepository) GetMessages(ctx context.Context, channelID string, limit int32) ([]models.Message, error) {
	result, err := r.client.Query(ctx, &dynamodb.QueryInput{
		TableName:              aws.String(messagesTable),
		KeyConditionExpression: aws.String("channel_id = :cid"),
		ExpressionAttributeValues: map[string]types.AttributeValue{
			":cid": &types.AttributeValueMemberS{Value: channelID},
		},
		ScanIndexForward: aws.Bool(false), // newest first
		Limit:            aws.Int32(limit),
	})
	if err != nil {
		return nil, err
	}

	var messages []models.Message
	err = attributevalue.UnmarshalListOfMaps(result.Items, &messages)
	if err != nil {
		return nil, err
	}

	// Reverse to get chronological order
	for i, j := 0, len(messages)-1; i < j; i, j = i+1, j-1 {
		messages[i], messages[j] = messages[j], messages[i]
	}

	return messages, nil
}
