package repository

import (
	"database/sql"
	"fmt"
	"log"

	_ "github.com/lib/pq"
)

func NewDatabase(connStr string) (*sql.DB, error) {
	db, err := sql.Open("postgres", connStr)
	if err != nil {
		log.Printf("error opening the database ---> %v", err.Error())
		return nil, err
	}
	log.Println("DATABASE OPENED")
	if err := db.Ping(); err != nil {
		log.Printf("error pinging the database ---> %v", err.Error())
		return nil, err
	}
	str := `
	CREATE TABLE IF NOT EXISTS users (
    id BIGSERIAL PRIMARY KEY,
    created_at TIMESTAMP NOT NULL DEFAULT NOW(),
    `

	var text string
	for i := 1; i <= 99; i++ {
		text += fmt.Sprintf(`FIELD%d TEXT NOT NULL`, i)
		if i != 99 {
			text += fmt.Sprintf(`, `)
		}
	}
	db_query := str + text + ");"

	if _, err = db.Exec(db_query); err != nil {
		log.Printf("error making the table ---> %v", err.Error())
		return nil, err
	}

	log.Println("TABLE CREATED")
	return db, nil
}
