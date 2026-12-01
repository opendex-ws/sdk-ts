# @opendex-ws/sdk

TypeScript SDK for the OpenDEX REST and realtime API.

```bash
pnpm add @opendex-ws/sdk
```

```ts
import { createOpenDexSdk } from "@opendex-ws/sdk";

const sdk = createOpenDexSdk({ environment: "https://api.opendex.ws", token });
const page = await sdk.rest.scannerV2.scannerTokens({ timeFrame: "1H" });
```

Generated from the OpenDEX OpenAPI + AsyncAPI documents. See
<https://portal.opendex.ws/docs/sdk/typescript>.
