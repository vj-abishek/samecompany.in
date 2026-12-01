package block

import (
	"fmt"
	"time"

	"samecompany/internal/db"
	"gorm.io/gorm"
)

func Current(database *gorm.DB, t time.Time) (*db.Block, error) {
	ist := time.FixedZone("IST", 5*60*60+30*60)
	hour := t.In(ist).Hour()

	var blocks []db.Block
	if err := database.Find(&blocks).Error; err != nil {
		return nil, err
	}

	for i := range blocks {
		b := &blocks[i]
		if b.EndHour == 24 {
			// Night block: 21–24 means hours 21, 22, 23
			if hour >= b.StartHour {
				return b, nil
			}
		} else {
			if hour >= b.StartHour && hour < b.EndHour {
				return b, nil
			}
		}
	}

	return nil, fmt.Errorf("no block found for hour %d", hour)
}
