package messaging

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net/http"
	"strings"
	"time"
	"uuid"

	"github.com/gin-gonic/gin"
	"github.com/go-playground/validator/v10"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"

	"github.com/gorilla/websocket"
	"seven.com/sockets/pkg/auth"
	"seven.com/sockets/pkg/db/mongodb"
	"seven.com/sockets/pkg/db/rmq"
	"seven.com/sockets/pkg/env"
)

var upgrader = websocket.Upgrader{
	ReadBufferSize:  1024,
	WriteBufferSize: 1024,
	CheckOrigin:     func(r *http.Request) bool { return true },
}

var validate = validator.New()

func OpenWS(ctx *gin.Context) {
	const handler = "open-ws-handler"

	//Retrieve Auth Context
	authCtx, err := auth.GetAuthCtx(ctx)
	if err != nil {
		return
	}

	//1. Upgrade HTTP connection to a websocket connection
	conn, err := upgrader.Upgrade(ctx.Writer, ctx.Request, nil)
	if err != nil {
		log.Printf("[%s] Failed to upgrade connection: %v", handler, err)
		return
	}
	defer conn.Close()

	log.Printf("[%s] New client connected successfully", handler)

	msgChan := make(chan *Msg, 256)
	errChan := make(chan *Msg, 256)

	//2. Register client in the global WS connection hub
	acctID := authCtx.Account.Id.String()
	WSHub.Register(acctID, msgChan, errChan)
	defer WSHub.Unregister(acctID) // Clean up on disconnect

	// Create a local context/cancel to coordinate clean shutdown between reader and writer routines
	writeCtx, cancel := context.WithCancel(context.Background())
	defer cancel()

	//3. Fetch undelivered messages for this recipient upon connection
	go func() {
		const handler = "ws-delivery-sync"
		syncCtx, syncCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer syncCancel()

		pendingMsgs, err := fetchPendingDeliveries(handler, syncCtx, authCtx.Account.Id)
		if err != nil {
			log.Printf("[%s] Failed to fetch pending deliveries for %s: %v", handler, acctID, err)
			return
		}

		log.Printf("[%s] Found %d undelivered messages for %s", handler, len(pendingMsgs), acctID)

		// Mark send each msg to the mssgChan and mark DELIVERED afterwards
		for _, m := range pendingMsgs {
			if writeCtx.Err() != nil {
				log.Printf("[%s] Connection closed before finishing delivery sync for %s", handler, acctID)
				return
			}

			rawBytes, err := json.Marshal(m)
			if err != nil {
				log.Printf("[%s] Failed to marshal pending msg %s: %v", handler, m.MsgID, err)
				continue
			}

			// 1. Push message to connected recipient
			select {
			case <-writeCtx.Done():
				log.Printf("[%s] Failed to mark msg %s delivered: %v", handler, m.MsgID, err)
				return
			case msgChan <- &Msg{Typ: websocket.TextMessage, Bytes: rawBytes}:

			}

			// 2. Mark DELIVERED in DB after queuing for the active connection
			m.Status = StatusDelivered
			updated, err := markMsgDelivered(syncCtx, m)
			if err != nil {
				log.Printf("[%s] Failed to update status for msg %s: %v", handler, m.MsgID, err)
				continue
			}

			if !updated {
				// Already marked DELIVERED by another concurrent sync/process
				continue
			}

			// Next: push message/status to recipient & notify sender (Step 3)
			_ = m
		}
	}()

	//4. WS Write loop in spawned goroutine
	go func() {
		const worker = "ws-writer"
		for {
			select {
			case <-writeCtx.Done():
				log.Printf("[%s] WS Writer shutting down", worker)
				return

			case errMsg, ok := <-errChan:
				if !ok {
					log.Printf("[%s] Error channel closed", worker)
					return
				}

				err := conn.WriteMessage(errMsg.Typ, errMsg.Bytes)
				if err != nil {
					log.Printf("[%s] Failed to write error message from receiver channel to WS: %v", worker, err)
					return
				}

			case msg, ok := <-msgChan:
				if !ok {
					log.Printf("[%s] Message channel closed", worker)
					return
				}

				err := conn.WriteMessage(msg.Typ, msg.Bytes)
				if err != nil {
					log.Printf("[%s] Failed to write message from receiver channel to WS: %v", worker, err)
					return
				}
			}
		}
	}()

	//5. WS Read Loop in handler
	for {
		//Read message from client
		msgTyp, msgBytes, err := conn.ReadMessage()
		if err != nil {
			if websocket.IsUnexpectedCloseError(err, websocket.CloseGoingAway, websocket.CloseAbnormalClosure) {
				log.Printf("[%s] Connection error: %v", handler, err)
			} else {
				log.Printf("[%s] Client disconnected", handler)
			}
			break
		}

		//Unmarshal
		var payload MsgPayload
		if err := json.Unmarshal(msgBytes, &payload); err != nil {
			writeErrorMsgToWS(handler, err, errChan, msgTyp, msgBytes)
			continue
		}

		// Validate the struct based on struct tags
		if err := validate.Struct(&payload); err != nil {
			writeErrorMsgToWS(handler, err, errChan, msgTyp, msgBytes)
			continue
		}

		if len(payload.Attachments) > 0 {
			// QUEUE: Object Storage
			err = rmq.PubEvent("", "", rmq.Event{
				AcctID:    acctID,
				Type:      rmq.TypeStoreObj,
				Payload:   payload,
				Timestamp: time.Now().Unix(),
			})

		} else {
			//Validate Empty Content
			if strings.TrimSpace(payload.Content) == "" {
				writeErrorMsgToWS(handler, fmt.Errorf("Empty content"), errChan, msgTyp, msgBytes)
				continue
			}

			// QUEUE: Msg Persistence
			err = rmq.PubEvent(env.RmqMsgXName, env.RmqMsgRoutingKey, rmq.Event{
				AcctID:    acctID,
				Type:      rmq.TypeCreateMsg,
				Payload:   payload,
				Timestamp: time.Now().Unix(),
			})
		}

		if err != nil {
			log.Println(err.Error())
			ctx.JSON(http.StatusInternalServerError, gin.H{"msg": "Unable to send new message event"})
			return
		}

		log.Printf("[%s] Passed message: %s to downstream handlers", handler, string(msgBytes))
	}

	//Cancel writer context
	cancel()
}

//-----------CREATE MSG-----------------

func PersistMsg(event *rmq.Event) error {
	const handler = "persist-msg-handler"

	if mongodb.DB == nil {
		return fmt.Errorf("[%s] Uninitialized Mongo DB Pool", handler)
	}

	switch event.Type {
	case rmq.TypeCreateMsg:
		{
			payload, err := castMsgPayload(event.Payload)
			if err != nil {
				return fmt.Errorf("[%s] Invalid Message Payload %v", handler, event)
			}

			collection := mongodb.DB.Collection("messages")

			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()

			// FAST-PATH IDEMPOTENCY CHECK:
			// Check if the message already exists BEFORE starting a transaction.
			var existing map[string]any
			err = collection.FindOne(ctx, bson.M{"_id": payload.MsgID}).Decode(&existing)
			if err == nil {
				// If FindOne successfully decodes a document, it's already persisted!
				log.Printf("[%s] Duplicate message detected (msg_id: %s). Treating as idempotent success.", handler, payload.MsgID)
				return nil
			} else if !errors.Is(err, mongo.ErrNoDocuments) {
				// If it's a real database error (not just "document not found"), return it
				return fmt.Errorf("[%s] Failed to check for existing message: %w", handler, err)
			}

			//	MONGODB TRANSACTIONAL SESSION
			_, err = mongodb.Txn(ctx, func(sessCtx context.Context) (any, error) {
				payload.From, _ = uuid.Parse(event.AcctID)
				payload.Status = StatusCreated
				payload.PersistedAt = time.Now().UTC()

				_, err = collection.InsertOne(sessCtx, payload)
				if err != nil {
					return nil, fmt.Errorf("[%s] Failed to persist message to DB: %w", handler, err)
				}

				log.Printf("[%s] Successfully persisted message to DB", handler)

				//Persist in Outbox
				collection = mongodb.DB.Collection(env.MSG_OUTBOX_COLL_NAME)
				_, err = collection.InsertOne(sessCtx, rmq.Event{
					AcctID: event.AcctID,
					Type:   rmq.TypeMsgCreated,
					Payload: map[string]any{
						"msg_id":       payload.MsgID.String(),
						"from":         payload.From.String(),
						"to":           payload.To.String(),
						"content":      payload.Content,
						"status":       payload.Status,
						"sent_at":      payload.SentAt,
						"persisted_at": payload.PersistedAt,
					},
					Timestamp: time.Now().Unix(),
				})

				if err != nil {
					return nil, fmt.Errorf("[%s] Failed to persist %s message event to outbox in DB: %w", handler, rmq.TypeMsgCreated, err)
				}

				log.Printf("[%s] Successfully persisted %s message event to outbox in DB", handler, rmq.TypeMsgCreated)
				return nil, nil
			})

			if err != nil {
				return err
			}
			return nil
		}
	default:
		return fmt.Errorf("[%s] Invalid event type for Message persistence: %s", handler, event.Type)
	}
}

func castMsgPayload(p any) (*MsgPayload, error) {
	// 1. Marshal the generic payload back into JSON bytes
	payloadBytes, err := json.Marshal(p)
	if err != nil {
		return nil, fmt.Errorf("failed to marshal event payload: %w", err)
	}

	// 2. Unmarshal into struct
	var payload MsgPayload
	if err := json.Unmarshal(payloadBytes, &payload); err != nil {
		return nil, fmt.Errorf("failed to decode into Payload struct: %w", err)
	}

	return &payload, nil
}

func writeErrorMsgToWS(handler string, err error, errChan chan *Msg, msgTyp int, msgBytes []byte) {
	log.Printf("[%s] Invalid message format: %v", handler, err)
	select {
	case errChan <- &Msg{Typ: msgTyp, Bytes: fmt.Appendf(msgBytes, ": Invalid message format")}:
	default:
		log.Printf("[%s] Error channel output buffer full, dropping message", handler)
	}
}

func NotifySender(event *rmq.Event) error {
	const handler = "notify-sender-handler"

	switch event.Type {
	case rmq.TypeMsgCreated, rmq.TypeMsgDelivered:

		msgPyld, err := castMsgPayload(event.Payload)
		if err != nil {
			return fmt.Errorf("[%s] Unable to cast msg payload: %w", handler, err)
		}

		statusPyld := MsgStatusResponsePayload{
			MsgId:  msgPyld.MsgID,
			Value:  msgPyld.Status,
			SentAt: msgPyld.SentAt,
		}

		bytes, err := json.Marshal(statusPyld)
		if err != nil {
			return fmt.Errorf("[%s] Failed to marshal status payload: %w", handler, err)
		}

		msg := &Msg{
			Typ:   1,
			Bytes: bytes,
		}

		success := WSHub.PushMsgChan(event.AcctID, msg)
		if !success {
			log.Printf("[%s] User offline. Message status update to client will occur upon reconnection", handler)
		}

		log.Printf("[%s] Sender notified of %s event", handler, event.Type)
		return nil
	default:
		return fmt.Errorf("[%s] Invalid event type for Message persistence: %s", handler, event.Type)
	}
}

//-----------DELIVER MSG-----------------

func fetchPendingDeliveries(handler string, ctx context.Context, recipientID uuid.UUID) ([]MsgPayload, error) {
	if mongodb.DB == nil {
		return nil, fmt.Errorf("[%s] uninitialized Mongo DB Pool", handler)
	}

	collection := mongodb.DB.Collection("messages")

	filter := bson.M{
		"to":     recipientID,
		"status": StatusCreated,
	}

	opts := options.Find().SetSort(bson.D{{Key: "sent_at", Value: 1}})

	cursor, err := collection.Find(ctx, filter, opts)
	if err != nil {
		return nil, fmt.Errorf("[%s] failed to query pending messages: %w", handler, err)
	}
	defer cursor.Close(ctx)

	var pending []MsgPayload
	if err := cursor.All(ctx, &pending); err != nil {
		return nil, fmt.Errorf("[%s] failed to decode pending messages: %w", handler, err)
	}

	return pending, nil
}

func markMsgDelivered(ctx context.Context, msg MsgPayload) (bool, error) {
	const handler = "msg-delivered-handler"
	msgCollection := mongodb.DB.Collection("messages")

	filter := bson.M{
		"msg_id": msg.MsgID,
		"status": StatusCreated,
	}

	update := bson.M{
		"$set": bson.M{
			"status":       StatusDelivered,
			"delivered_at": time.Now().UTC(),
		},
	}

	//	MONGODB TRANSACTIONAL SESSION
	resAny, err := mongodb.Txn(ctx, func(sessCtx context.Context) (any, error) {
		res, err := msgCollection.UpdateOne(sessCtx, filter, update)
		if err != nil {
			return false, fmt.Errorf("failed to mark message %s as delivered: %w", msg.MsgID, err)
		}

		//Persist in Outbox
		msgOutboxCollection := mongodb.DB.Collection(env.MSG_OUTBOX_COLL_NAME)
		_, err = msgOutboxCollection.InsertOne(sessCtx, rmq.Event{
			AcctID: msg.From.String(),
			Type:   rmq.TypeMsgDelivered,
			Payload: map[string]any{
				"msg_id":       msg.MsgID.String(),
				"from":         msg.From.String(),
				"to":           msg.To.String(),
				"content":      msg.Content,
				"status":       StatusDelivered,
				"sent_at":      msg.SentAt,
				"persisted_at": msg.PersistedAt,
			},
			Timestamp: time.Now().Unix(),
		})

		if err != nil {
			return nil, fmt.Errorf("[%s] Failed to persist %s message event to outbox in DB: %w", handler, rmq.TypeMsgDelivered, err)
		}

		log.Printf("[%s] Successfully persisted %s message event to outbox in DB", handler, rmq.TypeMsgDelivered)
		return res, nil
	})

	if err != nil {
		return false, err
	}

	res, ok := resAny.(*mongo.UpdateResult)
	if !ok || res == nil {
		return false, fmt.Errorf("unexpected transaction result for message %s", msg.MsgID)
	}

	return res.MatchedCount > 0, nil
}
