/** DI tokens in their own module to avoid circular imports with providers. */
export const REDIS_CLIENT = Symbol('REDIS_CLIENT');
export const SOCKET_EMITTER = Symbol('SOCKET_EMITTER');
