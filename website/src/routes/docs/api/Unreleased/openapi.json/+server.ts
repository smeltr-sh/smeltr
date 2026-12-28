import { json } from '@sveltejs/kit';
import openapi from '#lib/openapi.json';

export const prerender = true;

/** This commit's API as an OpenAPI file. `scripts/record-api.js` keeps each release's in `static/`. A release's address
 * differs from this one only in the release. */
export const GET = () => json(openapi);
