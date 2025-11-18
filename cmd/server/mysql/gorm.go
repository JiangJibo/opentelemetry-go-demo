package server_mysql

import (
	"context"
	"errors"
	"github.com/uptrace/opentelemetry-go-extra/otelgorm"
	"gorm.io/driver/mysql"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
	"time"
)

type User struct {
	ID        uint           `gorm:"primaryKey;autoIncrement"` // 主键，自增
	Username  string         `gorm:"size:50;not null;unique"`  // 用户名：varchar(50)，非空，唯一
	Email     string         `gorm:"size:100;not null;unique"` // 邮箱：varchar(100)，非空，唯一
	Age       int            `gorm:"default:0"`                // 年龄：默认值 0
	Status    bool           `gorm:"default:true"`             // 状态：默认 true（启用）
	CreatedAt time.Time      `gorm:"autoCreateTime"`           // 创建时间：自动填充
	UpdatedAt time.Time      `gorm:"autoUpdateTime"`           // 更新时间：自动填充
	DeletedAt gorm.DeletedAt `gorm:"index"`                    // 软删除标识：gorm.DeletedAt 类型自动支持软删除
}

func (user *User) TableName() string {
	return "user"
}

// 迁移表结构（创建 t_users 表）
func migrateTable(db *gorm.DB) error {
	// AutoMigrate：不存在则创建，存在则更新表结构（不会删除字段）
	return db.AutoMigrate(&User{})
}

func initDB() (*gorm.DB, error) {
	// 适配低版本 MySQL（如 5.6、5.7）的 DSN
	dsn := "root:sky@tcp(localhost:3306)/jjb?charset=utf8mb4&parseTime=True&loc=Local&multiStatements=true"
	db, err := gorm.Open(mysql.Open(dsn), &gorm.Config{
		// 日志配置：开发环境显示 SQL 语句（可选）
		Logger: logger.Default.LogMode(logger.Info),
	})

	if err := db.Use(otelgorm.NewPlugin()); err != nil {
		return nil, err
	}

	if err != nil {
		return nil, err
	}
	// 配置连接池（关键：避免频繁创建连接，提升性能）
	sqlDB, err := db.DB()
	sqlDB.SetMaxIdleConns(10)
	sqlDB.SetMaxOpenConns(100)
	sqlDB.SetConnMaxLifetime(time.Hour)

	if err := migrateTable(db); err != nil {
		panic("表迁移失败：" + err.Error())
		return nil, err
	}

	return db, nil
}

func createUser(ctx context.Context, db *gorm.DB, user *User) error {
	return db.WithContext(ctx).Create(user).Error
}

// 批量创建用户（高效，一次 SQL 插入多条）
func batchCreateUsers(ctx context.Context, db *gorm.DB, users []*User) error {
	return db.WithContext(ctx).CreateInBatches(users, 100).Error // 每 100 条批量插入一次
}

// 根据 ID 查询单个用户
func getUserByID(ctx context.Context, db *gorm.DB, id uint) (*User, error) {
	var user User
	result := db.WithContext(ctx).First(&user, id) // First：查询第一条匹配记录（按主键排序）
	// 处理错误：记录不存在会返回 gorm.ErrRecordNotFound
	if errors.Is(result.Error, gorm.ErrRecordNotFound) {
		return nil, nil // 无数据返回 nil
	}
	return &user, result.Error
}

// 更新单个用户部分字段（推荐：只更新需要修改的字段）
func updateUser(ctx context.Context, db *gorm.DB, id uint, updates map[string]interface{}) error {
	return db.WithContext(ctx).Model(&User{}).Where("id = ?", id).Updates(updates).Error
}

// 更新单个字段（高效）
func updateUserAge(ctx context.Context, db *gorm.DB, id uint, age int) error {
	return db.WithContext(ctx).Model(&User{}).Where("id = ?", id).Update("age", age).Error
}

// 软删除（默认）：仅设置 DeletedAt 字段为当前时间
func softDeleteUser(ctx context.Context, db *gorm.DB, id uint) error {
	return db.WithContext(ctx).Delete(&User{}, id).Error
}

// 物理删除：真正删除数据库中的记录（谨慎使用）
func hardDeleteUser(ctx context.Context, db *gorm.DB, id uint) error {
	// Unscoped() 忽略软删除，执行物理删除
	return db.WithContext(ctx).Unscoped().Delete(&User{}, id).Error
}

// 批量软删除
func batchSoftDeleteUsers(ctx context.Context, db *gorm.DB, ids []uint) error {
	return db.WithContext(ctx).Where("id IN (?)", ids).Delete(&User{}).Error
}
