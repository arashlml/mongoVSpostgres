package repository

import (
	"context"
	"log"
	"postgres/entity"
	"sync/atomic"

	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/options"
)

type MongoRepository struct {
	collection        *mongo.Collection
	AllTheInsertsSize int64
	doneChannel       chan struct{}
	numOfInsert       int64
}

func NewMongoRepository(client *mongo.Client, dbName, collectionName string, numOfInsert int64) *MongoRepository {
	r := &MongoRepository{
		collection:  client.Database(dbName).Collection(collectionName),
		numOfInsert: numOfInsert,
		doneChannel: make(chan struct{}),
	}
	return r
}

func (r *MongoRepository) BatchInsert(ctx context.Context, users []entity.User) error {
	if len(users) == 0 {
		log.Println("MONGO REPO: NO USERS TO INSERT")
		return nil
	}
	docs := make([]interface{}, len(users))
	for i, u := range users {
		docs[i] = u
	}

	opts := options.InsertMany().SetOrdered(false)

	_, err := r.collection.InsertMany(ctx, docs, opts)
	if err != nil {
		log.Printf("MONGO REPO: ERROR INSERTING BATCH: %v", err)
		return err
	}
	atomic.AddInt64(&r.AllTheInsertsSize, int64(len(users)))
	//log.Printf("MONGO REPO: INSERTED BATCH LEN=%d ✅", len(users))
	r.ValidateInserts()
	return nil
}

func (r *MongoRepository) ValidateInserts() {
	if atomic.LoadInt64(&r.AllTheInsertsSize) >= r.numOfInsert {
		log.Println("MONGO REPO: ALL INSERTS MADE")
		close(r.doneChannel)
	}
}
func (r *MongoRepository) DoneChan() <-chan struct{} {
	return r.doneChannel
}
