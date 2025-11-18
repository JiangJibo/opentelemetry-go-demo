package server_mysql

import (
	"context"
	"gorm.io/gorm"
	"log"
)

var gormDB *gorm.DB

func init() {
	var err error
	gormDB, err = initDB()
	if err != nil {
		panic("Init gorm error: " + err.Error())
		return
	}
}

func DoMysql(ctx context.Context) error {
	user, err := getUserByID(ctx, gormDB, 1)
	if err != nil {
		return err
	}
	if user == nil {
		err = createUser(ctx, gormDB, &User{Username: "bob", Email: "450210669@gmail.com", Age: 18})
		if err != nil {
			return err
		}
	}

	log.Printf("user: %s", &user)
	return nil

}
