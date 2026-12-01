package db

import "gorm.io/gorm"

func SeedBlocks(db *gorm.DB) error {
	blocks := []Block{
		{Name: "off-hours", StartHour: 0, EndHour: 6, IsOffHours: true},
		{Name: "morning", StartHour: 6, EndHour: 10, IsOffHours: false},
		{Name: "flow", StartHour: 10, EndHour: 17, IsOffHours: false},
		{Name: "evening", StartHour: 17, EndHour: 21, IsOffHours: false},
		{Name: "night", StartHour: 21, EndHour: 24, IsOffHours: false},
	}

	for _, b := range blocks {
		if err := db.Where(Block{Name: b.Name}).FirstOrCreate(&b).Error; err != nil {
			return err
		}
	}
	return nil
}
