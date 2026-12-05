package db

import (
	"github.com/glebarez/sqlite"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

func Open(path string) (*gorm.DB, error) {
	db, err := gorm.Open(sqlite.Open(path), &gorm.Config{
		Logger: logger.Default.LogMode(logger.Warn),
	})
	if err != nil {
		return nil, err
	}

	if err := db.SetupJoinTable(&Block{}, "Songs", &BlockSong{}); err != nil {
		return nil, err
	}
	if err := db.SetupJoinTable(&Song{}, "Blocks", &BlockSong{}); err != nil {
		return nil, err
	}

	if err := db.AutoMigrate(
		&Block{},
		&Song{},
		&BlockSong{},
		&RJDrop{},
		&PlayHistory{},
		&StreamState{},
		&SongNote{},
	); err != nil {
		return nil, err
	}

	return db, nil
}
