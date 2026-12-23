import { z } from 'zod';

export const positiveIntFromEnv = (defaultValue?: number) => {
  const base = z
    .string()
    .regex(/^\d+$/, { error: 'must be a positive integer' })
    .transform((v) => Number.parseInt(v, 10))
    .refine((v) => Number.isSafeInteger(v) && v > 0, {
      error: 'must be a positive safe integer',
    });

  return defaultValue === undefined
    ? base
    : z.preprocess((v) => (v === undefined || v === '' ? String(defaultValue) : v), base);
};

export const booleanFromEnv = (defaultValue: boolean) =>
  z.preprocess((v) => {
    if (v === undefined || v === '') {
      return String(defaultValue);
    }
    if (typeof v === 'boolean') {
      return String(v);
    }
    if (typeof v === 'string' || typeof v === 'number') {
      return String(v).toLowerCase();
    }
    return v;
  }, z.enum(['true', 'false', '1', '0']).transform((v) => v === 'true' || v === '1'));

export const nonEmptySecret = (minLength = 16) =>
  z.string().min(minLength, { error: `must be at least ${minLength} characters` });

export function parseEnv<T extends z.ZodType>(
  schema: T,
  source: Record<string, string | undefined> = process.env,
): z.infer<T> {
  const parsed = schema.safeParse(source);
  if (!parsed.success) {
    const details = parsed.error.issues
      .map((issue) => `${issue.path.join('.') || '<root>'}: ${issue.message}`)
      .join('; ');
    throw new Error(`Invalid environment configuration: ${details}`);
  }
  return parsed.data;
}
