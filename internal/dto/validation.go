package dto

import (
	"fmt"
	"reflect"
	"strings"

	"github.com/go-playground/validator/v10"
)

var validate = newValidator()

func newValidator() *validator.Validate {
	v := validator.New(validator.WithRequiredStructEnabled())
	v.RegisterTagNameFunc(func(field reflect.StructField) string {
		return field.Tag.Get("json")
	})
	if err := v.RegisterValidation("jobname", func(fl validator.FieldLevel) bool {
		name := fl.Field().String()
		return strings.TrimSpace(name) != "" && !strings.ContainsRune(name, '\x00')
	}); err != nil {
		panic(err)
	}
	return v
}

// ValidationError describes a field error safe to return to the caller.
type ValidationError string

func (e ValidationError) Error() string { return string(e) }

func validateParams(params any) error {
	err := validate.Struct(params)
	fields, ok := err.(validator.ValidationErrors)
	if !ok || len(fields) == 0 {
		return err
	}
	field := fields[0]
	switch field.Tag() {
	case "required":
		return ValidationError(field.Field() + " is required")
	case "uuid_rfc4122":
		return ValidationError(field.Field() + " must be a UUID")
	case "jobname":
		return ValidationError(field.Field() + " must be nonblank and contain no NUL characters")
	case "gte":
		return ValidationError(fmt.Sprintf("%s must be at least %s", field.Field(), field.Param()))
	case "max":
		return ValidationError(fmt.Sprintf("%s must be at most %s characters", field.Field(), field.Param()))
	default:
		return ValidationError(field.Field() + " is invalid")
	}
}

func (p EnqueueParams) Validate() error   { return validateParams(p) }
func (p DequeueParams) Validate() error   { return validateParams(p) }
func (p ClaimParams) Validate() error     { return validateParams(p) }
func (p NackParams) Validate() error      { return validateParams(p) }
func (p HeartbeatParams) Validate() error { return validateParams(p) }
