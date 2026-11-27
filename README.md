# @opendex/sdk

TypeScript SDK for the OpenDEX REST and realtime API.

```bash
pnpm add @opendex/sdk
```

```ts
import { createOpenDexSdk } from "@opendex/sdk";

const sdk = createOpenDexSdk({ environment: "https://api.opendex.ws", token });
const page = await sdk.rest.scannerV2.scannerTokens({ timeFrame: "1H" });
```

Generated from the OpenDEX OpenAPI + AsyncAPI documents. See
<https://docs.opendex.ws/docs/sdk/typescript>.
