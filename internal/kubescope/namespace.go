package kubescope

import (
	"flag"
	"fmt"

	"k8s.io/apimachinery/pkg/util/validation"
	"sigs.k8s.io/controller-runtime/pkg/cache"
)

// WatchNamespaceFlag restricts Kubernetes access to one namespace when specified.
func WatchNamespaceFlag(flags *flag.FlagSet) *string {
	var namespace string
	flags.Func("watch-namespace", "Limit watches and requests to this namespace (default all namespaces)", func(value string) error {
		if len(validation.IsDNS1123Label(value)) != 0 {
			return fmt.Errorf("invalid namespace %q", value)
		}
		namespace = value
		return nil
	})
	return &namespace
}

func CacheNamespaces(namespace string) map[string]cache.Config {
	if namespace == "" {
		return nil
	}
	return map[string]cache.Config{namespace: {}}
}
