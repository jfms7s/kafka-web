import { ApiError } from './client'

/** Error messages by input name, as a form shows them under its inputs. */
export type FieldErrors = Partial<Record<string, string>>

/**
 * Show a failed request's error where it belongs (spec §8): under the input the server named
 * in `field` when the form has that input (replacing the form's field errors), otherwise as a
 * toast.
 */
export function applyFieldError(
  error: unknown,
  knownFields: readonly string[],
  setErrors: (errors: FieldErrors) => void,
  toast: (error: unknown) => void,
): void {
  if (error instanceof ApiError && error.field && knownFields.includes(error.field)) {
    setErrors({ [error.field]: error.message })
  } else {
    toast(error)
  }
}
