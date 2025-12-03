package repository

import (
	"context"
	"database/sql"
	"fmt"
	"log"
	"postgres/entity"
	"strings"
	"sync/atomic"

	_ "github.com/lib/pq"
)

type PostgresRepository struct {
	db                 *sql.DB
	numOfInsert        int64
	allNumberOfInserts int64
	doneChannel        chan struct{}
}

func NewRepository(db *sql.DB, allNumberOfInserts int64) *PostgresRepository {
	return &PostgresRepository{
		db:                 db,
		allNumberOfInserts: allNumberOfInserts,
		doneChannel:        make(chan struct{}),
	}
}

func (r *PostgresRepository) BatchInsert(ctx context.Context, users []entity.User) (err error) {
	if len(users) == 0 {
		log.Println("REPOSITORY: USERS IS EMPTY")
		return nil
	}
	const paramsPerUser = 99
	tx, err := r.db.BeginTx(ctx, nil)

	if err != nil {
		log.Printf("REPOSITORY: ERROR BEGIN THE DATABASE %v\n", err)
		return err
	}

	defer func() {
		if err != nil {
			log.Println("REPOSITORY: error --> ", err.Error())
			_ = tx.Rollback()
		}
	}()
	var sb strings.Builder
	sb.WriteString("INSERT INTO users (")
	for i := 1; i <= paramsPerUser; i++ {
		if i > 1 {
			sb.WriteByte(',')
		}
		sb.WriteString(fmt.Sprintf("FIELD%d", i))
	}
	sb.WriteString(") VALUES ")
	args := make([]any, 0, len(users)*paramsPerUser)
	argCounter := 1
	for ui, u := range users {
		sb.WriteByte('(')

		for j := 0; j < paramsPerUser; j++ {
			if j > 0 {
				sb.WriteByte(',')
			}
			sb.WriteString(fmt.Sprintf("$%d", argCounter))
			args = append(args, u.Fields[j])
			argCounter++
		}

		sb.WriteByte(')')

		if ui != len(users)-1 {
			sb.WriteByte(',')
		}
	}
	if _, err = tx.ExecContext(ctx, sb.String(), args...); err != nil {
		log.Println("REPOSITORY: EXECUTE ERROR: ", err)
		return err
	}
	atomic.AddInt64(&r.numOfInsert, int64(len(users)))
	r.ValidateInserts()
	return tx.Commit()
}

func (r *PostgresRepository) ValidateInserts() {
	if atomic.LoadInt64(&r.numOfInsert) >= r.allNumberOfInserts {
		log.Println("REPOSITORY: ALL INSERTS HAS BEEN MADE")
		close(r.doneChannel)
	}
}
func (r *PostgresRepository) DoneChan() <-chan struct{} {
	return r.doneChannel
}
