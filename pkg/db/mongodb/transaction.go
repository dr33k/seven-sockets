package mongodb

import (
	"context"
	"fmt"
	"log"
)

func Txn(ctx context.Context, f func(sessCtx context.Context) (any, error)) (any, error) {
	const handler = "mongo-txn-handler"

	//	MONGODB TRANSACTIONAL SESSION
	session, err := Client.StartSession()
	if err != nil {
		return nil, fmt.Errorf("[%s] Failed to start mongo session: %w", handler, err)
	}
	defer session.EndSession(ctx)

	res, err := session.WithTransaction(ctx, f)

	if err != nil {
		return nil, fmt.Errorf("[%s] Transaction execution failed (rolled back): %w", handler, err)
	}

	log.Printf("[%s] Successfully executed transaction", handler)
	return res, nil
}
