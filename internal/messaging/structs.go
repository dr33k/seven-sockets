package messaging

import (
	"time"
	"uuid"
)

type Msg struct {
	Typ   int
	Bytes []byte
}

type FileAttachment struct {
	FileID   uuid.UUID `json:"file_id" bson:"file_id"`
	FileName string    `json:"file_name" bson:"file_name"`
	MimeType string    `json:"mime_type" bson:"mime_type"`
	Size     int64     `json:"size" bson:"size"`
}


type PayloadStatus string
const(
	StatusCreated PayloadStatus = "CREATED"
	StatusDelivered PayloadStatus = "DELIVERED"
	StatusRead PayloadStatus = "READ"
)

type MsgPayload struct {
	MsgID   uuid.UUID `json:"msg_id" bson:"msg_id" validate:"required"`
	From      uuid.UUID `json:"from" bson:"from"`
	To      uuid.UUID `json:"to" bson:"to" validate:"required"`
	Content string    `json:"content" bson:"content" validate:"required"`
	Status PayloadStatus	  `json:"status" bson:"status"`
	Attachments []FileAttachment `json:"attachments,omitempty" bson:"attachments,omitempty" validate:"omitempty"`
	SentAt      time.Time        `json:"sent_at" bson:"sent_at" validate:"required"`
	PersistedAt time.Time        `json:"persisted_at" bson:"persisted_at"`
}

type MsgStatusResponsePayload struct {
	MsgId  uuid.UUID `json:"msg_id" validate:"required"`
	Value  PayloadStatus    `json:"value"`
	SentAt time.Time `json:"timestamp"`
}
