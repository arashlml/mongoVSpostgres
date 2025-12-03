package service

import (
	"context"
	"log"
	"postgres/entity"
	"sync"
	"time"

	"github.com/arashlml/batcherV3"
)

type Repository interface {
	BatchInsert(ctx context.Context, users []entity.User) (err error)
	DoneChan() <-chan struct{}
}
type Service struct {
	repo            Repository
	batcher         *batcherV3.Batcher[entity.User]
	numberOfWorkers int
}

func NewService(batcher *batcherV3.Batcher[entity.User], repo Repository, numberOfWorkers int) *Service {
	s := &Service{
		repo:            repo,
		batcher:         batcher,
		numberOfWorkers: numberOfWorkers,
	}
	go s.Shutdown()
	go s.CalculateInsertingTime(s.numberOfWorkers)
	return s
}

func (s *Service) BatchUser(ctx context.Context, user entity.User) {
	err := s.batcher.Add(user)
	if err != nil {
		log.Printf("SERVICE: ERROR ADDING TO CHANNEL %v ", err.Error())
	}
}
func (s *Service) Shutdown() {
	doneChan := s.repo.DoneChan()

	<-doneChan

	s.batcher.Close()

	log.Println("SERVICE: DONE CHANNEL MESSAGE RECEIVED!")
}

func (s *Service) CalculateInsertingTime(workerCount int) {
	channel := s.batcher.OutChan()
	start := time.Now()

	var wg sync.WaitGroup

	for i := 1; i <= workerCount; i++ {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()
			for msg := range channel {
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)

				if err := s.repo.BatchInsert(ctx, msg); err != nil {
					log.Printf("Worker %d: ERROR INSERTING: %v", workerID, err)
				}
				cancel()
			}
		}(i)
	}
	wg.Wait()

	totalElapsed := time.Since(start)
	log.Printf("✅ Total time for all inserts: %s", totalElapsed)

}
