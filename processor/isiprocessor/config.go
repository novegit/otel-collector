
package isiprocessor

import (
    "fmt"
)

type Config struct {
    LabelName    string   `mapstructure:"label_name"`
    DefaultValue string   `mapstructure:"default_value"`
    Attribute    string   `mapstructure:"attribute"`
    DeleteFields []string `mapstructure:"delete_fields"`
    InjectPurposeInLogs  bool     `mapstructure:"inject_purpose_in_logs"`
    InjectPurposeInMetrics bool   `mapstructure:"inject_purpose_in_metrics"`
}

// Validate prüft, ob die Konfiguration gültig ist
func (cfg *Config) Validate() error {
    if cfg.LabelName == "" {
        return fmt.Errorf("label_name parameter not set")
    }
    if cfg.DefaultValue == "" {
        return fmt.Errorf("default_value parameter not set")
    }
    return nil
}
