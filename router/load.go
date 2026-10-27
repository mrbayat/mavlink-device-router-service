package router

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/joho/godotenv"
)

// Load reads config.{APP_ENV}.yaml and fills secrets from the environment.
// Relative cert paths resolve against the YAML file's directory.
func Load() (*Settings, error) {
	if err := loadDotEnv(); err != nil {
		return nil, err
	}
	env := strings.TrimSpace(os.Getenv("APP_ENV"))
	if env == "" {
		return nil, fmt.Errorf("%w: APP_ENV is required", ErrInvalidConfig)
	}
	path, err := resolveYAMLPath(env)
	if err != nil {
		return nil, err
	}
	settings, err := LoadSettings(path)
	if err != nil {
		return nil, err
	}
	if settings.Environment != env {
		return nil, fmt.Errorf("%w: environment is %q but APP_ENV is %q", ErrInvalidConfig, settings.Environment, env)
	}
	return settings, nil
}

func loadDotEnv() error {
	for _, p := range []string{".env", filepath.Join("..", ".env")} {
		st, err := os.Stat(p)
		if err != nil {
			if os.IsNotExist(err) {
				continue
			}
			return err
		}
		if !st.IsDir() {
			return godotenv.Load(p)
		}
	}
	return nil
}

func resolveYAMLPath(env string) (string, error) {
	name := fmt.Sprintf("config.%s.yaml", env)
	candidates := []string{
		filepath.Join(".", "config", name),
		filepath.Join("..", "config", name),
	}
	var tried []string
	for _, p := range candidates {
		if abs, err := filepath.Abs(p); err == nil {
			tried = append(tried, abs)
		} else {
			tried = append(tried, p)
		}
		if st, err := os.Stat(p); err == nil && !st.IsDir() {
			return p, nil
		}
	}
	return "", fmt.Errorf("%w: config file %s not found (searched: %s)", ErrInvalidConfig, name, strings.Join(tried, ", "))
}
