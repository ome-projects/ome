package agentconfig

import (
	"fmt"
	"math"
	"strconv"
	"time"

	"github.com/spf13/viper"
)

// TransferSetting describes one number read from an agent's transfer settings.
type TransferSetting struct {
	key      string
	value    int64
	inMiB    bool
	duration bool
}

func Count(key string, value int) TransferSetting {
	return TransferSetting{key: key, value: int64(value)}
}

func PartSize(key string, mebibytes int) TransferSetting {
	return TransferSetting{key: key, value: int64(mebibytes), inMiB: true}
}

func Delay(key string, value time.Duration) TransferSetting {
	return TransferSetting{key: key, value: int64(value), duration: true}
}

// CheckTransferInput checks the number in the file or environment before the
// caller accepts Viper's conversion to an integer.
func CheckTransferInput(v *viper.Viper, settings []TransferSetting) error {
	for _, s := range settings {
		raw := v.Get(s.key)
		if raw == nil {
			continue
		}
		if s.duration {
			switch raw.(type) {
			case string, time.Duration:
				// Viper checks the units of a duration string when it reads the struct.
				continue
			}
		}
		n, err := strconv.ParseInt(v.GetString(s.key), 0, 64)
		if err != nil || n != s.value {
			return fmt.Errorf("%s must be a whole number", s.key)
		}
	}
	return nil
}

// ValidateTransferSettings checks counts and the byte sizes the object store uses.
func ValidateTransferSettings(settings []TransferSetting) error {
	for _, s := range settings {
		if s.value <= 0 {
			return fmt.Errorf("%s must be set and positive in the agent config", s.key)
		}
		if s.inMiB && s.value > math.MaxInt>>20 {
			return fmt.Errorf("%s is too large to express in bytes", s.key)
		}
	}
	return nil
}
