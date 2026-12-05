package db

import (
	"time"

	"gorm.io/gorm"
)

type Block struct {
	gorm.Model
	Name       string `gorm:"uniqueIndex;not null"`
	StartHour  int    `gorm:"not null"`
	EndHour    int    `gorm:"not null"`
	IsOffHours bool   `gorm:"default:false"`
	Songs      []Song `gorm:"many2many:block_songs;"`
}

type Song struct {
	gorm.Model
	Title        string  `gorm:"not null"`
	Artist       string  `gorm:"not null"`
	Language     string  `gorm:"not null"`
	DurationSecs int     `gorm:"not null"`
	R2Key        string  `gorm:"uniqueIndex;not null"`
	Blocks       []Block `gorm:"many2many:block_songs;"`
}

type BlockSong struct {
	BlockID   uint      `gorm:"primaryKey"`
	SongID    uint      `gorm:"primaryKey"`
	Weight    int       `gorm:"default:5"`
	CreatedAt time.Time
	UpdatedAt time.Time
}

type RJDrop struct {
	gorm.Model
	R2Key        string `gorm:"not null"`
	Trigger      string `gorm:"not null"` // block_start | between_songs
	BlockID      *uint
	Block        *Block
	DurationSecs int `gorm:"not null"`
}

type PlayHistory struct {
	ID       uint      `gorm:"primaryKey;autoIncrement"`
	SongID   uint      `gorm:"not null;index"`
	Song     Song
	PlayedAt time.Time `gorm:"autoCreateTime;index"`
}

// SongNote is a persistent observation the agent writes about a song.
// It reads these back before picking to build intuition across sessions.
// Block context (if relevant) is written into the note text itself, not a column.
type SongNote struct {
	ID        uint      `gorm:"primaryKey;autoIncrement"`
	SongID    uint      `gorm:"not null;index"`
	Song      Song
	Note      string    `gorm:"not null"`
	CreatedAt time.Time `gorm:"index"`
}

type StreamState struct {
	ID             uint  `gorm:"primaryKey"`
	CurrentBlockID uint  `gorm:"not null"`
	CurrentBlock   Block
	CurrentSongID  uint  `gorm:"not null"`
	CurrentSong    Song
	SongStartedAt  time.Time `gorm:"not null"`
	NextSongID     *uint
	NextSong       *Song
	SkipRequested  bool      `gorm:"default:false"`
	UpdatedAt      time.Time
}
