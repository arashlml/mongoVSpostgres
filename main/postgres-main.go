package main

import (
	"context"
	"log"
	"postgres/entity"
	"postgres/repository"
	"postgres/service"
	"sync"
	"sync/atomic"
	"time"

	"github.com/arashlml/batcherV3"
)

func FloodUsersWithWorkers(ctx context.Context, service *service.Service, total, workers int) {
	jobs := make(chan struct{}, total)
	results := make(chan struct{}, total)
	var j int64
	for i := 0; i < total; i++ {
		jobs <- struct{}{}
	}
	close(jobs)

	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range jobs {
				user := entity.GenerateUser()
				atomic.AddInt64(&j, 1)
				service.BatchUser(ctx, user)
				results <- struct{}{}
			}
		}()
	}

	wg.Wait()
	close(results)

	log.Println("✅ ALL USERS SENT TO BATCHER")
	log.Println("j= ", j)
}

func main() {
	connStr := "postgres://postgres:postgres@localhost:5432/mydb?sslmode=disable"
	db, err := repository.NewDatabase(connStr)
	if err != nil {
		log.Fatalf("error happened! %v ", err)
	}
	repo := repository.NewRepository(db, 1_000_000)
	cargo := batcherV3.NewBatcher[entity.User](100, 2*time.Second, 1_000_000)
	s := service.NewService(cargo, repo, 5)
	FloodUsersWithWorkers(context.Background(), s, 1_000_000, 5)

	<-repo.DoneChan()

	time.Sleep(3 * time.Second)

	log.Println("✅✅JOB IS DONE✅✅")
}
