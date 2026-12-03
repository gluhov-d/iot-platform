//go:build integration

// Package itsupport — общие средства интеграционных тестов router-manager (в сервис не входит, собирается только с тегом integration).
package itsupport

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strconv"
	"strings"
)

// rolePlaceholder — плейсхолдер Flyway в GRANT миграций; db-migrator подставляет в него ROUTER_MANAGER_DB_USER (ADR-0026).
const rolePlaceholder = "${router_manager_role}"

// MigrationsDir возвращает каталог миграций router-manager из db-migrator (абсолютный путь по расположению этого файла).
func MigrationsDir() string {
	_, file, _, _ := runtime.Caller(0)
	return filepath.Join(filepath.Dir(file), "..", "..", "..", "db-migrator", "src", "main", "resources", "db", "migration", "router-manager")
}

// ApplyMigrations накатывает все миграции V<n>__*.sql по возрастанию версии, подставляя имя роли в плейсхолдер, как Flyway.
// exec выполняет текст скрипта под владельцем базы. Остаток плейсхолдера после подстановки — ошибка (его не подставил бы и Flyway).
func ApplyMigrations(ctx context.Context, exec func(ctx context.Context, sql string) error, role string) error {
	files, err := filepath.Glob(filepath.Join(MigrationsDir(), "V*__*.sql"))
	if err != nil {
		return err
	}
	if len(files) == 0 {
		return fmt.Errorf("миграции router-manager не найдены в %s", MigrationsDir())
	}
	sort.Slice(files, func(i, j int) bool { return version(files[i]) < version(files[j]) })
	for _, f := range files {
		raw, err := os.ReadFile(f)
		if err != nil {
			return fmt.Errorf("чтение %s: %w", filepath.Base(f), err)
		}
		sql := strings.ReplaceAll(string(raw), rolePlaceholder, role)
		if strings.Contains(sql, "${") {
			return fmt.Errorf("%s: неподставленный плейсхолдер", filepath.Base(f))
		}
		if err := exec(ctx, sql); err != nil {
			return fmt.Errorf("применение %s: %w", filepath.Base(f), err)
		}
	}
	return nil
}

func version(path string) int {
	name := strings.TrimPrefix(filepath.Base(path), "V")
	n, _ := strconv.Atoi(name[:strings.Index(name, "__")])
	return n
}
