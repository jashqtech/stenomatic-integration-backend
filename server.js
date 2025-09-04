const grpc = require("@grpc/grpc-js");
const protoLoader = require("@grpc/proto-loader");
const WebSocket = require("ws");
require("dotenv").config();

const packageDef = protoLoader.loadSync("stenomatic.proto", {
  keepCase: true,
  longs: String,
  enums: String,
  defaults: true,
  oneofs: true,
});
const grpcObject = grpc.loadPackageDefinition(packageDef);

const client = new grpcObject.stenomatic.Stenomatic(
  "api.stenomatic.com:443",
  grpc.credentials.createSsl()
);

// Performance optimizations
const wss = new WebSocket.Server({ 
  port: 3001,
  perMessageDeflate: false, // Disable compression for lower latency
  maxPayload: 64 * 1024, // 64KB max payload
}, () => console.log("Backend running on port 3001"));

// Connection tracking
let activeConnections = 0;

wss.on("connection", (ws, req) => {
  activeConnections++;
  console.log(`Frontend connected. Active connections: ${activeConnections}`);
  console.log(`Client IP: ${req.socket.remoteAddress}`);

  // Connection state
  let grpcCall = null;
  let isConfigSent = false;
  let audioBuffer = [];
  let lastAudioTime = Date.now();

  // Create metadata with error handling
  const metadata = new grpc.Metadata();
  metadata.add("x-mint-api-key", process.env.STENOMATIC_API_KEY || "1RL1eF2EMuNYKaCN2hq3n8yKMsGEsN6vSxgnHuNFNqj58HjykZLFvdUNxXmRmxtWHEu6KzG9bVcmptSw3LmYVJD");

  // Initialize gRPC stream with retry logic
  const initializeGrpcStream = () => {
    try {
      grpcCall = client.VoiceTranslate(metadata);
      
      // Enhanced config with performance optimizations
      const configPayload = {
        config: {
          audio_language_code: "hi-IN",
          target_languages_codes: ["en-US"],
          audio_encoding: "LINEAR_16_PCM",
          voice: {
            gender: "MALE",
            audio_encoding: "RIFF_LINEAR_16",
            audio_sample_rate: 16000,
          },
          phrases: [],
          // Performance settings
          interim_results: true, // Get partial results
          single_utterance: false, // Continuous recognition
          max_alternatives: 1, // Reduce processing overhead
        },
      };
      
      console.log("Sending optimized config");
      grpcCall.write(configPayload);
      isConfigSent = true;

      // Handle gRPC responses with better error handling
      grpcCall.on("data", (resp) => {
        try {
          // Handle TTS audio with optimization
          if (resp.tts && resp.tts.length > 0) {
            resp.tts.forEach((tts) => {
              if (ws.readyState === WebSocket.OPEN) {
                console.log(`Sending TTS audio: ${tts.language_code}, size: ${tts.audio.length}`);
                // Send as Buffer for better performance
                ws.send(Buffer.from(tts.audio));
              }
            });
          }
          
          // Handle translations with timestamps
          if (resp.translations && resp.translations.length > 0) {
            resp.translations.forEach((translation) => {
              if (ws.readyState === WebSocket.OPEN) {
                console.log(`Translation [${translation.language_code}]: ${translation.text}`);
                ws.send(JSON.stringify({ 
                  translated_text: translation.text,
                  language_code: translation.language_code,
                  timestamp: Date.now()
                }));
              }
            });
          }
          
          // Handle recognition with confidence scores
          if (resp.recognition) {
            if (ws.readyState === WebSocket.OPEN) {
              ws.send(JSON.stringify({ 
                recognition: resp.recognition,
                timestamp: Date.now()
              }));
            }
          }
          
          // Handle partial results for better UX
          if (resp.partial_translation) {
            if (ws.readyState === WebSocket.OPEN) {
              ws.send(JSON.stringify({ 
                partial_translation: resp.partial_translation,
                timestamp: Date.now()
              }));
            }
          }
        } catch (error) {
          console.error("Error processing gRPC response:", error);
          if (ws.readyState === WebSocket.OPEN) {
            ws.send(JSON.stringify({ error: "Response processing error" }));
          }
        }
      });

      grpcCall.on("error", (err) => {
        console.error("gRPC error:", err.message);
        if (ws.readyState === WebSocket.OPEN) {
          ws.send(JSON.stringify({ 
            error: err.message,
            error_code: err.code,
            timestamp: Date.now()
          }));
        }
        
        // Attempt to reconnect after error
        setTimeout(() => {
          if (ws.readyState === WebSocket.OPEN) {
            console.log("Attempting to reconnect gRPC stream...");
            initializeGrpcStream();
          }
        }, 2000);
      });

      grpcCall.on("end", () => {
        console.log("gRPC stream ended");
        if (ws.readyState === WebSocket.OPEN) {
          ws.send(JSON.stringify({ info: "Stream ended" }));
        }
      });

    } catch (error) {
      console.error("Failed to initialize gRPC stream:", error);
      if (ws.readyState === WebSocket.OPEN) {
        ws.send(JSON.stringify({ error: "Failed to initialize translation service" }));
      }
    }
  };

  // Initialize the gRPC stream
  initializeGrpcStream();

  // Handle incoming audio with buffering for performance
  ws.on("message", (msg) => {
    try {
      const currentTime = Date.now();
      
      // Basic rate limiting to prevent overwhelming the service
      if (currentTime - lastAudioTime < 10) { // Min 10ms between audio chunks
        return;
      }
      lastAudioTime = currentTime;

      if (grpcCall && isConfigSent && msg instanceof Buffer) {
        // Optional: Buffer small chunks to reduce gRPC calls
        audioBuffer.push(msg);
        
        // Send when buffer reaches optimal size or timeout
        const bufferSize = audioBuffer.reduce((total, chunk) => total + chunk.length, 0);
        
        if (bufferSize >= 3200 || audioBuffer.length >= 5) { // ~100ms of audio or 5 chunks
          const combinedBuffer = Buffer.concat(audioBuffer);
          grpcCall.write({ audio_content: combinedBuffer });
          audioBuffer = [];
          console.log(`Sent buffered audio: ${combinedBuffer.length} bytes`);
        }
      }
    } catch (error) {
      console.error("Error processing audio message:", error);
    }
  });

  // Enhanced connection cleanup
  ws.on("close", (code, reason) => {
    activeConnections--;
    console.log(`Frontend disconnected. Code: ${code}, Reason: ${reason}`);
    console.log(`Active connections: ${activeConnections}`);
    
    // Cleanup
    if (grpcCall) {
      try {
        grpcCall.end();
      } catch (error) {
        console.error("Error ending gRPC call:", error);
      }
    }
    audioBuffer = [];
  });

  // Handle WebSocket errors
  ws.on("error", (err) => {
    console.error("WebSocket error:", err.message);
    activeConnections--;
  });

  // Send periodic heartbeat to keep connection alive
  const heartbeat = setInterval(() => {
    if (ws.readyState === WebSocket.OPEN) {
      ws.send(JSON.stringify({ 
        heartbeat: true, 
        timestamp: Date.now(),
        active_connections: activeConnections
      }));
    } else {
      clearInterval(heartbeat);
    }
  }, 30000); // Every 30 seconds

  // Cleanup heartbeat on close
  ws.on("close", () => clearInterval(heartbeat));
});

// Graceful shutdown
process.on('SIGTERM', () => {
  console.log('SIGTERM received, shutting down gracefully...');
  wss.close(() => {
    console.log('WebSocket server closed');
    process.exit(0);
  });
});

process.on('SIGINT', () => {
  console.log('SIGINT received, shutting down gracefully...');
  wss.close(() => {
    console.log('WebSocket server closed');
    process.exit(0);
  });
});