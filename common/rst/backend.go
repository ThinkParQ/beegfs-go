package rst

import (
	"context"
	"fmt"
	"slices"

	"github.com/thinkparq/protobuf/go/flex"
	"google.golang.org/protobuf/proto"
)

// This file resolves backends and checks them. A backend is the named connection to one remote
// store, such as an S3 endpoint and its credentials, of one RST type. Targets of that type name it
// in their backend field and inherit from it. A backend is not an RST: it has no ID and no
// provider, and no stub or job names it. A backend names no backend, so there is one level: a
// value comes from the target or from its backend, and no rule for precedence or loops is needed.
//
// Terms used here:
//   - The definition of a target or backend is what is stored for it: only the values it sets
//     itself.
//   - The effective configuration of a target is its definition with every value it leaves unset
//     taken from its backend. Providers are built from it.
//
// What a backend holds is decided by the kind of each setting of its type (see the owner rules at
// the top of targettype.go).
//
// Rules for what a configuration inherits. "Unset" is the zero value, because the generated proto3
// fields cannot tell an unset value from a zero one:
//   - A setting is inherited when the configuration's value is "".
//   - fast-start-max-size is inherited when it is 0.
//   - A keyed list is inherited per entry. Every entry whose key the configuration lacks is copied
//     whole from the backend. An entry with the same key replaces the backend's entry whole: its
//     fields are never merged with the backend's.
//   - unavailable is inherited when the configuration has none. The inherited message starts with
//     "backend <name>: ", so a target's state says where it came from. A target's own state wins,
//     so an admin's note on one target is not hidden by a note on its backend.
//   - id, name and backend are never inherited.
//
// So a configuration cannot clear a value its backend sets, or remove an entry its backend has.

// Overlay returns over with every value it leaves unset taken from base. base is usually over's
// backend. Neither argument is modified. Both must have the same type, and the type must be
// registered, because the type's declaration says what its settings and lists are.
func Overlay(base, over *flex.RemoteStorageTarget) (*flex.RemoteStorageTarget, error) {
	if err := CheckBackendType(base, over); err != nil {
		return nil, err
	}
	t, ok := TargetTypeOf(over)
	if !ok {
		return nil, fmt.Errorf("%s configurations cannot have backends", TypeName(over))
	}
	result := proto.Clone(over).(*flex.RemoteStorageTarget)

	if !result.HasUnavailable() && base.HasUnavailable() {
		result.SetUnavailable(&flex.RSTUnavailable{
			Message: fmt.Sprintf("backend %s: %s", base.GetName(), base.GetUnavailable().GetMessage()),
			Since:   base.GetUnavailable().GetSince(),
		})
	}
	if result.GetPolicies().GetFastStartMaxSize() == 0 && base.GetPolicies().GetFastStartMaxSize() != 0 {
		if !result.HasPolicies() {
			result.SetPolicies(&flex.RemoteStorageTarget_Policies{})
		}
		result.GetPolicies().SetFastStartMaxSize(base.GetPolicies().GetFastStartMaxSize())
	}
	for _, s := range t.Settings() {
		if s.Get(result) != "" {
			continue
		}
		if v := s.Get(base); v != "" {
			if err := s.Set(result, v); err != nil {
				return nil, fmt.Errorf("unable to inherit %s: %w", s.Key, err)
			}
		}
	}
	for _, list := range t.Lists() {
		own := listEntryKeys(list, result)
		for _, entry := range list.Entries(base) {
			if slices.Contains(own, entry.Key) {
				continue
			}
			if err := list.CopyEntry(result, base, entry.Key); err != nil {
				return nil, fmt.Errorf("unable to inherit %s %q: %w", list.Flag(), entry.Key, err)
			}
		}
	}
	return result, nil
}

// CheckBackendType returns an error when target, which names backend, has another type than the
// backend. A backend describes one kind of store, so only targets of its type can use it. Remote
// and the CLI both call it, so the two refuse a mismatch with the same message.
func CheckBackendType(backend, target *flex.RemoteStorageTarget) error {
	if backend.WhichType() != target.WhichType() {
		return fmt.Errorf("backend %q is of type %s, but the target is of type %s", backend.GetName(), TypeName(backend), TypeName(target))
	}
	return nil
}

// backendOf returns the backend config names, or nil when it names none. backends maps each
// backend's name to its definition. It returns an error when the backend does not exist, or names a
// backend of its own. Remote never stores such a backend (ValidateBackend), so the second error
// means the backends were not read from Remote.
func backendOf(config *flex.RemoteStorageTarget, backends map[string]*flex.RemoteStorageTarget) (*flex.RemoteStorageTarget, error) {
	name := config.GetBackend()
	if name == "" {
		return nil, nil
	}
	backend, ok := backends[name]
	if !ok {
		return nil, fmt.Errorf("backend %q does not exist", name)
	}
	if backend.GetBackend() != "" {
		return nil, fmt.Errorf("backend %q names backend %q, but a backend cannot have a backend", name, backend.GetBackend())
	}
	return backend, nil
}

// Resolve returns the effective configuration of config: its definition with every unset value
// taken from its backend (see Overlay). backends maps each backend's name to its definition. The
// result names no backend, because it no longer depends on one. So renaming a backend, which
// changes only the names its targets hold, changes no effective configuration, and rebuilds no
// provider. A config without a backend is returned as a copy.
func Resolve(config *flex.RemoteStorageTarget, backends map[string]*flex.RemoteStorageTarget) (*flex.RemoteStorageTarget, error) {
	backend, err := backendOf(config, backends)
	if err != nil {
		return nil, err
	}
	effective := proto.Clone(config).(*flex.RemoteStorageTarget)
	if backend != nil {
		if effective, err = Overlay(backend, effective); err != nil {
			return nil, err
		}
	}
	effective.SetBackend("")
	return effective, nil
}

// Inherited returns the sorted keys of what config takes from its backend, config.GetBackend(). A
// key is named the way the CLI names it:
//   - a setting by its key, such as "endpoint-url";
//   - fast-start-max-size by that name;
//   - a list entry as <flag>=<key>, such as "storage-class=GLACIER".
func Inherited(config *flex.RemoteStorageTarget, backends map[string]*flex.RemoteStorageTarget) ([]string, error) {
	backend, err := backendOf(config, backends)
	if err != nil {
		return nil, err
	}
	inherited := []string{}
	t, ok := TargetTypeOf(config)
	if !ok || backend == nil {
		return inherited, nil
	}
	effective, err := Overlay(backend, config)
	if err != nil {
		return nil, err
	}
	own := ownKeys(t, config)
	for _, key := range ownKeys(t, effective) {
		if !slices.Contains(own, key) {
			inherited = append(inherited, key)
		}
	}
	slices.Sort(inherited)
	return inherited, nil
}

// ownKeys returns every value config sets, named as Inherited names them.
func ownKeys(t TargetType, config *flex.RemoteStorageTarget) []string {
	keys := []string{}
	if config.GetPolicies().GetFastStartMaxSize() != 0 {
		keys = append(keys, "fast-start-max-size")
	}
	for _, s := range t.Settings() {
		if s.Get(config) != "" {
			keys = append(keys, s.Key)
		}
	}
	for _, list := range t.Lists() {
		for _, key := range listEntryKeys(list, config) {
			keys = append(keys, list.Flag()+"="+key)
		}
	}
	return keys
}

func listEntryKeys(list KeyedList, config *flex.RemoteStorageTarget) []string {
	keys := []string{}
	for _, entry := range list.Entries(config) {
		keys = append(keys, entry.Key)
	}
	return keys
}

// ValidateBackend returns an error when backend is not a valid backend on its own. It never
// contacts the store, so Remote runs it on every backend change. The checks, in order:
//   - Its type is registered, because the type's declaration says what a backend holds.
//   - It names no backend. Backends have one level (see the top of this file).
//   - It follows the owner rules of a backend (CheckDefinitionSettings): it sets every required
//     connection setting, and no bucket. The error names every such setting at once.
//   - Each list entry is complete, such as a storage class with a check-time (see
//     KeyedList.ValidateEntries).
//
// It does not check that a value is well formed, such as the endpoint URL. A type may reach its
// store over another protocol, and only contacting the store proves a value works. VerifyBackend
// does that.
func ValidateBackend(backend *flex.RemoteStorageTarget) error {
	t, ok := TargetTypeOf(backend)
	if !ok {
		return fmt.Errorf("%s configurations cannot be backends", TypeName(backend))
	}
	if backend.GetBackend() != "" {
		return fmt.Errorf("a backend cannot name a backend (it names %q)", backend.GetBackend())
	}
	missing, conflicting := CheckDefinitionSettings(t, BackendDefinition, func(s Setting) bool { return s.Get(backend) != "" })
	if err := definitionSettingsError(t, BackendDefinition, missing, conflicting); err != nil {
		return err
	}
	for _, list := range t.Lists() {
		if err := list.ValidateEntries(backend); err != nil {
			return err
		}
	}
	return nil
}

// BackendUnavailable reports whether backend may not take work, and why. The CLI calls it to show a
// backend's state. The rules:
//   - A backend that fails ValidateBackend is unavailable, with the error as its reason. That wins
//     over an admin's note, because the backend cannot be used either way. Remote reaches the same
//     answer, because CheckStoredTarget runs ValidateBackend on the backend of every target.
//   - Otherwise its own unavailable field decides.
//
// It reads only the definition and contacts nothing. A backend's environment, such as its CA
// bundle, is not checked here. Such a failure shows on each target that names the backend, when its
// provider fails to build.
func BackendUnavailable(backend *flex.RemoteStorageTarget) (reason string, unavailable bool) {
	if err := ValidateBackend(backend); err != nil {
		return SetUpReason(err), true
	}
	if backend.HasUnavailable() {
		return backend.GetUnavailable().GetMessage(), true
	}
	return "", false
}

// VerifyBackend runs ValidateBackend, then ContactBackend. So the type's VerifyBackend only ever
// sees a valid backend.
func VerifyBackend(ctx context.Context, backend *flex.RemoteStorageTarget) (note string, err error) {
	if err := ValidateBackend(backend); err != nil {
		return "", err
	}
	return ContactBackend(ctx, backend)
}

// ContactBackend checks that backend reaches its store, and that the store accepts its
// credentials, through the type's VerifyBackend. It is the one function in this file that contacts
// the store. It runs no other check, so a caller that has not run ValidateBackend calls
// VerifyBackend instead. note is a detail about a check that passed, or "".
func ContactBackend(ctx context.Context, backend *flex.RemoteStorageTarget) (note string, err error) {
	t, ok := TargetTypeOf(backend)
	if !ok {
		return "", fmt.Errorf("%s configurations cannot be backends", TypeName(backend))
	}
	return t.VerifyBackend(ctx, backend)
}

// copyListEntry replaces the entry of dst that matches, or appends one, with a copy of the entry of
// src that matches. KeyedList.CopyEntry implementations call it with their own entry type. It
// returns the new dst slice, or an error when src has no matching entry.
func copyListEntry[T proto.Message](dst, src []T, matches func(T) bool, describe string) ([]T, error) {
	i := slices.IndexFunc(src, matches)
	if i < 0 {
		return nil, fmt.Errorf("there is no %s to copy", describe)
	}
	entry := proto.Clone(src[i]).(T)
	if j := slices.IndexFunc(dst, matches); j >= 0 {
		dst[j] = entry
		return dst, nil
	}
	return append(dst, entry), nil
}

// upsertListEntry returns entries and the entry that matches. When none matches, it appends
// newEntry and returns the longer slice. KeyedList.Upsert implementations call it with their own
// entry type, then change the returned entry in place.
func upsertListEntry[T any](entries []T, matches func(T) bool, newEntry T) ([]T, T) {
	if i := slices.IndexFunc(entries, matches); i >= 0 {
		return entries, entries[i]
	}
	return append(entries, newEntry), newEntry
}

// removeListEntry returns entries without the entry that matches, or false when none matches.
// KeyedList.Remove implementations call it with their own entry type.
func removeListEntry[T any](entries []T, matches func(T) bool) ([]T, bool) {
	i := slices.IndexFunc(entries, matches)
	if i < 0 {
		return entries, false
	}
	return slices.Delete(entries, i, i+1), true
}
