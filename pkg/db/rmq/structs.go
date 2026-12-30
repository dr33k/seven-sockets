package rmq

import (
	"github.com/rabbitmq/amqp091-go"
	"go.mongodb.org/mongo-driver/v2/bson"
)

type RabbitMQClient struct {
	Conn    *amqp091.Connection
	Channel *amqp091.Channel
}

type Event struct {
	ID        bson.ObjectID `json:"id" bson:"_id,omitempty"`
	Type      EventType `json:"event_type" bson:"event_type"`
	AcctID    string `json:"acct_id" bson:"acct_id"`
	Payload   any `json:"payload" bson:"payload"`
	Timestamp int64  `json:"timestamp" bson:"timestamp"`
}

type EventType string
const(
	TypeHeartbeat EventType = "HEARTBEAT"


	TypeCreateMsg EventType = "CREATE_MSG"
	TypeStoreObj EventType = "STORE_OBJ"
	TypeMsgCreated EventType = "MSG_CREATED"
	TypeMsgDelivered EventType = "MSG_DELIVERED"

)
