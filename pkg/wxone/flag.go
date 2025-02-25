/*
Copyright 2021 The Kubernetes Authors.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package wxone

import (
	"flag"
	"fmt"
	"strings"
)

// StringArray is a flag.Value implementation that allows to specify
// a comma-separated list of strings on the command line.
type StringArray []string

// Set is an implementation of flag.Value.Set.
func (s *StringArray) Set(value string) error {
	parts := strings.Split(value, ",")
	for _, part := range parts {
		*s = append(*s, strings.TrimSpace(part))
	}
	return nil
}

// String is an implementation of flag.Value.String.
func (s *StringArray) String() string {
	return fmt.Sprintf("%v", []string(*s))
}

var _ flag.Value = &StringArray{}
