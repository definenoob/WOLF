// =============================================================================
// shard-worker-optimized.ts
// =============================================================================

import { newQuickJSWASMModule, RELEASE_SYNC } from 'quickjs-emscripten';
import { S3Client, GetObjectCommand } from '@aws-sdk/client-s3';
import wasmModule from './quickjs.wasm';

// Increased batch size because we are now just passing strings, not serializing objects.
const BATCH_SIZE = 2000;

interface Env {
    // Fallback/Default credentials if not provided in request
    AWS_ACCESS_KEY_ID?: string;
    AWS_SECRET_ACCESS_KEY?: string;
    AWS_REGION?: string;
    AWS_ENDPOINT_URL?: string;
}

interface DbReference {
    bucket: string;
    key: string;
}

interface ShardRequest {
    map: string;
    reduce: string;
    
    // S3 Location Targets
    bucket: string;
    key: string; 

    // Dynamic Credentials (Optional - overrides Env)
    aws_access_key_id?: string;
    aws_secret_access_key?: string;
    aws_region?: string;
    aws_endpoint?: string;

    db_reduce?: any | DbReference;
    db_merge?: any | DbReference;
}

// -----------------------------------------------------------------------------
// S3 Helper Utilities
// -----------------------------------------------------------------------------

interface S3Config {
    accessKeyId: string;
    secretAccessKey: string;
    region: string;
    endpoint?: string;
}

function getS3Client(config: S3Config): S3Client {
    return new S3Client({
        region: config.region,
        endpoint: config.endpoint,
        credentials: {
            accessKeyId: config.accessKeyId,
            secretAccessKey: config.secretAccessKey,
        },
    });
}

function isDbReference(value: any): value is DbReference {
    return (
        value &&
        typeof value === 'object' &&
        typeof value.key === 'string' &&
        typeof value.bucket === 'string'
    );
}

async function resolveDbParam(
    param: any | DbReference | undefined,
    s3: S3Client,
    maxRetries = 3
): Promise<any> {
    if (param === undefined) return undefined;

    if (isDbReference(param)) {
        let lastError: Error | null = null;
        for (let attempt = 0; attempt < maxRetries; attempt++) {
            try {
                const command = new GetObjectCommand({
                    Bucket: param.bucket,
                    Key: param.key
                });
                
                const response = await s3.send(command);
                if (!response.Body) throw new Error(`DB ref empty body: ${param.key}`);

                const text = await response.Body.transformToString();
                try { return JSON.parse(text); } catch { return text; }
            } catch (e: any) {
                lastError = e;
                if (attempt < maxRetries - 1) {
                    await new Promise((r) => setTimeout(r, 100 * Math.pow(2, attempt)));
                }
            }
        }
        throw new Error(`DB fetch failed for s3://${param.bucket}/${param.key}: ${lastError?.message}`);
    }
    return param;
}

// -----------------------------------------------------------------------------
// QuickJS Setup
// -----------------------------------------------------------------------------

const QuickJSModulePromise = newQuickJSWASMModule({
    type: 'sync',
    importFFI: RELEASE_SYNC.importFFI,
    importModuleLoader: async () => {
        const originalImport = await RELEASE_SYNC.importModuleLoader();
        const loader = (originalImport as any).default || originalImport;
        return (options: any = {}) => {
            return loader({
                ...options,
                wasmBinary: new Uint8Array(0),
                instantiateWasm: (imports: any, successCallback: Function) => {
                    WebAssembly.instantiate(wasmModule, imports).then(
                        (instance) => successCallback(instance)
                    );
                    return {};
                },
            });
        };
    },
} as any);

// -----------------------------------------------------------------------------
// Main Worker
// -----------------------------------------------------------------------------

export default {
    async fetch(request: Request, env: Env): Promise<Response> {
        const startTime = performance.now();
        let s3TimeAccumulator = 0;

        // 1. Parse Request
        let req: ShardRequest;
        try {
            req = (await request.json()) as ShardRequest;
            if(!req.bucket || !req.key) {
                 return Response.json({ error: 'invalid_request', message: 'Missing bucket or key' }, { status: 400 });
            }
        } catch (e) {
            return Response.json({ error: 'invalid_request_json' }, { status: 400 });
        }

        // 2. Resolve AWS Config (Request > Env)
        const accessKeyId = req.aws_access_key_id || env.AWS_ACCESS_KEY_ID;
        const secretAccessKey = req.aws_secret_access_key || env.AWS_SECRET_ACCESS_KEY;
        const region = req.aws_region || env.AWS_REGION || 'auto';
        const endpoint = req.aws_endpoint || env.AWS_ENDPOINT_URL;

        if (!accessKeyId || !secretAccessKey) {
            return Response.json({ error: 'missing_credentials', message: 'AWS credentials must be provided in request body or env' }, { status: 401 });
        }

        const s3 = getS3Client({
            accessKeyId,
            secretAccessKey,
            region,
            endpoint
        });

        const { map: mapCode, reduce: reduceCode, bucket, key } = req;

        // 3. Resolve DB params (Auxiliary Data)
        let dbr: any, dbm: any;
        try {
            const tDbStart = performance.now();
            [dbr, dbm] = await Promise.all([
                resolveDbParam(req.db_reduce, s3),
                resolveDbParam(req.db_merge, s3),
            ]);
            s3TimeAccumulator += (performance.now() - tDbStart);
        } catch (e: any) {
            return Response.json({ error: 'db_fetch_failed', message: e.message });
        }

        const dbrInjection = dbr !== undefined ? JSON.stringify(dbr) : 'undefined';
        const dbmInjection = dbm !== undefined ? JSON.stringify(dbm) : 'undefined';

        // 4. Fetch Main Data Shard from S3
        const tShardStart = performance.now();
        let s3Stream: ReadableStream | null = null;
        
        try {
            const command = new GetObjectCommand({
                Bucket: bucket,
                Key: key
            });
            const response = await s3.send(command);
            
            if (!response.Body) {
                 return Response.json({ result: null, error: 'empty_body', key });
            }
            s3Stream = response.Body as unknown as ReadableStream;
            
        } catch(e: any) {
            return Response.json({ result: null, error: 's3_fetch_error', message: e.message, key });
        }
        
        s3TimeAccumulator += (performance.now() - tShardStart);

        // 5. Initialize QuickJS
        const QuickJS = await QuickJSModulePromise;
        const runtime = QuickJS.newRuntime();
        runtime.setMemoryLimit(1024 * 1024 * 105); 
        const vm = runtime.newContext();

        let processedLines = 0;
        let skippedLines = 0;
        let mapErrorCount = 0;
        let reduceErrorCount = 0;

        try {
            // 6. Setup Logic (JS runtime logic)
            const setupCode = `
                globalThis.dbr = ${dbrInjection};
                globalThis.dbm = ${dbmInjection};

                globalThis.userMap = function(entry) { ${mapCode} };
                globalThis.userReduce = function(a, b) { ${reduceCode} };
                globalThis.globalAcc = null;
                globalThis.mapErrorCount = 0;
                globalThis.reduceErrorCount = 0;

                globalThis.processBatch = function(batchJson) {
                    var entries;
                    try { 
                        entries = JSON.parse(batchJson); 
                    } catch(e) { 
                        return; 
                    }
                    
                    for (var i = 0; i < entries.length; i++) {
                        var mapped;
                        try {
                            mapped = userMap(entries[i]);
                        } catch (e) {
                            mapErrorCount++;
                            continue;
                        }
                        if (mapped !== undefined && mapped !== null) {
                            try {
                                globalAcc = userReduce(globalAcc, mapped);
                            } catch (e) {
                                reduceErrorCount++;
                            }
                        }
                    }
                };

                globalThis.initResultGen = function() {
                    globalThis.resultGen = (function*() {
                        if (globalAcc === null || globalAcc === undefined) { yield "null"; return; }
                        if (typeof globalAcc !== 'object') { yield JSON.stringify(globalAcc); return; }

                        yield "{";
                        var first = true;
                        for (var k in globalAcc) {
                            if (!first) yield ",";
                            yield JSON.stringify(k) + ":" + JSON.stringify(globalAcc[k]);
                            delete globalAcc[k];
                            first = false;
                        }
                        yield "}";
                        globalAcc = null;
                    })();
                };

                globalThis.nextResultChunk = function() {
                    var res = "";
                    var count = 0;
                    while (count < 50) { 
                        var n = globalThis.resultGen.next();
                        if (n.done) {
                            if (res.length === 0) return undefined;
                            return res;
                        }
                        res += n.value;
                        count++;
                    }
                    return res;
                };
            `;

            const setupResult = vm.evalCode(setupCode);
            if (setupResult.error) {
                const error = vm.dump(setupResult.error);
                setupResult.error.dispose();
                throw new Error(`Syntax Error: ${JSON.stringify(error)}`);
            }
            setupResult.value.dispose();

            const processHandle = vm.getProp(vm.global, 'processBatch');

            // 7. Stream Processing
            let streamToRead = s3Stream;
            if (key.endsWith('.gz')) {
                streamToRead = s3Stream.pipeThrough(new DecompressionStream('gzip'));
            }

            const reader = streamToRead.getReader();
            const decoder = new TextDecoder();

            let partialLine = '';
            let batchBuffer = '[';
            let currentBatchCount = 0;
            let batchExecCount = 0;

            while (true) {
                const tReadStart = performance.now();
                const { done, value } = await reader.read();
                s3TimeAccumulator += (performance.now() - tReadStart);

                if (done) break;

                const chunk = decoder.decode(value, { stream: true });
                const lines = (partialLine + chunk).split('\n');
                partialLine = lines.pop() || ''; 

                for (let i = 0; i < lines.length; i++) {
                    const line = lines[i];
                    if (line.length === 0) continue; 

                    if (currentBatchCount > 0) {
                        batchBuffer += ',' + line;
                    } else {
                        batchBuffer += line;
                    }
                    
                    currentBatchCount++;
                    processedLines++;

                    if (currentBatchCount >= BATCH_SIZE) {
                        batchBuffer += ']'; 

                        const batchHandle = vm.newString(batchBuffer);
                        const res = vm.callFunction(processHandle, vm.undefined, batchHandle);
                        batchHandle.dispose();

                        if (res.error) {
                            const errorData = vm.dump(res.error);
                            res.error.dispose();
                            throw new Error(`QuickJS Batch Failed: ${JSON.stringify(errorData)}`);
                        } else {
                            res.value.dispose();
                        }

                        batchBuffer = '[';
                        currentBatchCount = 0;
                        batchExecCount++;

                        if (batchExecCount % 50 === 0) {
                            runtime.executePendingJobs();
                        }
                    }
                }
            }

            const remaining = decoder.decode();
            if (remaining) partialLine += remaining;

            if (partialLine.trim()) {
                if (currentBatchCount > 0) batchBuffer += ',';
                batchBuffer += partialLine;
                currentBatchCount++;
                processedLines++;
            }

            if (currentBatchCount > 0) {
                batchBuffer += ']';
                const batchHandle = vm.newString(batchBuffer);
                const res = vm.callFunction(processHandle, vm.undefined, batchHandle);
                batchHandle.dispose();
                if (res.error) {
                    const errorData = vm.dump(res.error);
                    res.error.dispose();
                    throw new Error(`QuickJS Final Batch Failed: ${JSON.stringify(errorData)}`);
                } else {
                    res.value.dispose();
                }
            }

            processHandle.dispose();

            // 8. Output & Telemetry
            runtime.executePendingJobs();

            const mapErrorHandle = vm.getProp(vm.global, 'mapErrorCount');
            const reduceErrorHandle = vm.getProp(vm.global, 'reduceErrorCount');
            mapErrorCount = vm.getNumber(mapErrorHandle);
            reduceErrorCount = vm.getNumber(reduceErrorHandle);
            mapErrorHandle.dispose();
            reduceErrorHandle.dispose();

            const initGenHandle = vm.getProp(vm.global, 'initResultGen');
            const initGenResult = vm.callFunction(initGenHandle, vm.undefined);
            if (initGenResult.error) {
                const errorData = vm.dump(initGenResult.error);
                initGenResult.error.dispose();
                throw new Error(`QuickJS initResultGen Failed: ${JSON.stringify(errorData)}`);
            }
            initGenResult.value.dispose();
            initGenHandle.dispose();

            const totalExecutionTime = performance.now() - startTime;
            const cpuTime = Math.max(0, totalExecutionTime - s3TimeAccumulator);

            const nextChunkHandle = vm.getProp(vm.global, 'nextResultChunk');
            const { readable, writable } = new TransformStream();
            const writer = writable.getWriter();
            const encoder = new TextEncoder();
            let hasStartedResult = false;

            // Stream response
            (async () => {
                try {
                    await writer.write(encoder.encode(`{"result":`));
                    hasStartedResult = true;

                    while (true) {
                        const result = vm.callFunction(nextChunkHandle, vm.undefined);
                        const chunkHandle = vm.unwrapResult(result);
                        if (vm.typeof(chunkHandle) === 'undefined') {
                            chunkHandle.dispose();
                            break;
                        }
                        const chunkStr = vm.getString(chunkHandle);
                        chunkHandle.dispose();
                        await writer.write(encoder.encode(chunkStr));
                    }

                    await writer.write(encoder.encode(
                        `,"processedLines":${processedLines}` +
                        `,"skippedLines":${skippedLines}` +
                        `,"mapErrorCount":${mapErrorCount}` +
                        `,"reduceErrorCount":${reduceErrorCount}` +
                        `,"s3TimeMs":${s3TimeAccumulator.toFixed(2)}` +
                        `,"cpuTimeMs":${cpuTime.toFixed(2)}` +
                        `,"key":"${key}"}`
                    ));
                } catch (e: any) {
                    const safeMessage = e.message.replace(/"/g, '\\"');
                    const errJson = `,"error":"${safeMessage}"` +
                                    `,"processedLines":${processedLines}` +
                                    `,"s3TimeMs":${s3TimeAccumulator.toFixed(2)}` +
                                    `,"key":"${key}"`;
                    
                    if (hasStartedResult) {
                        await writer.write(encoder.encode(errJson + "}")); 
                    } else {
                        await writer.write(encoder.encode("{" + errJson.substring(1) + "}"));
                    }
                } finally {
                    await writer.close();
                    try { nextChunkHandle.dispose(); } catch {}
                    try { vm.dispose(); } catch {}
                    try { runtime.dispose(); } catch {}
                }
            })();

            return new Response(readable, {
                headers: { 'Content-Type': 'application/json' },
            });

        } catch (e: any) {
            try { if (vm && (vm as any).alive) vm.dispose(); } catch {}
            try { if (runtime && (runtime as any).alive) runtime.dispose(); } catch {}

            const totalTime = performance.now() - startTime;
            const fallbackCpu = Math.max(0, totalTime - s3TimeAccumulator);

            return Response.json({
                error: 'execution_error',
                message: e.message,
                processedLines,
                s3TimeMs: s3TimeAccumulator.toFixed(2),
                cpuTimeMs: fallbackCpu.toFixed(2),
                key,
            }, { status: 500 });
        }
    },
};