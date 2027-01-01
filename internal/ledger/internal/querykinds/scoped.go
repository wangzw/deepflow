package querykinds

import (
	"slices"
	"strconv"
	"strings"

	"github.com/wangzw/deepflow/internal/base/ids"
)

// requiredItems returns the identifiers under the filter item, without
// repeats and in the order given. An absent or empty filter wraps
// querykind.ErrInvalidFilter.
func requiredItems(filter map[string]any) ([]ids.ItemID, error) {
	given, err := idValues[ids.ItemID](filter, "item")
	if err != nil {
		return nil, err
	}
	if len(given) == 0 {
		return nil, invalidKey("item", "is required")
	}
	var items []ids.ItemID
	for _, it := range given {
		if !slices.Contains(items, it) {
			items = append(items, it)
		}
	}
	return items, nil
}

// itemWindow pages an ascending list of records that hang on items: all is in
// the order of items and by num within an item. The cursor holds the item and
// num of the last record; one naming an item not in items, or a malformed num,
// wraps querykind.ErrInvalidFilter.
func itemWindow[T any](kind string, all []T, items []ids.ItemID, cursor string, limit int,
	item func(T) ids.ItemID, num func(T) int,
) ([]T, int, string, error) {
	key, err := decodeCursor(kind, cursor, 2)
	if err != nil {
		return nil, 0, "", err
	}
	posRank, posNum := -1, 0
	if key != nil {
		n, convErr := strconv.Atoi(key[1])
		posRank = slices.Index(items, ids.ItemID(key[0]))
		if convErr != nil || posRank < 0 {
			return nil, 0, "", invalidCursor()
		}
		posNum = n
	}
	return window(kind, all, 2, cursor, limit,
		func(v T) []string { return []string{string(item(v)), strconv.Itoa(num(v))} },
		func(v T, _ []string) bool {
			rank := slices.Index(items, item(v))
			return rank > posRank || rank == posRank && num(v) > posNum
		})
}

// scopedID splits the identifier "<item>/<rest>" of a record that hangs on an
// item; ok is false for any other form.
func scopedID(id string) (item ids.ItemID, rest string, ok bool) {
	head, rest, found := strings.Cut(id, "/")
	if !found || rest == "" || strings.Contains(rest, "/") {
		return "", "", false
	}
	item, err := ids.Parse[ids.ItemID](head)
	if err != nil {
		return "", "", false
	}
	return item, rest, true
}

// scopedName writes the identifier "<item>/<rest>".
func scopedName(item ids.ItemID, rest string) string {
	return string(item) + "/" + rest
}

// canonicalInt reads s as a positive decimal number written without sign or
// leading zeros.
func canonicalInt(s string) (int, bool) {
	n, err := strconv.Atoi(s)
	if err != nil || n < 1 || strconv.Itoa(n) != s {
		return 0, false
	}
	return n, true
}
