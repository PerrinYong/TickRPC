#pragma once

#include "CoreMinimal.h"
#include "Containers/Queue.h"
#include "Containers/Ticker.h"
#include "Dom/JsonObject.h"
#include "HAL/Runnable.h"
#include "HAL/RunnableThread.h"
#include "Misc/OutputDevice.h"
#include "Runtime/Launch/Resources/Version.h"
#include "Sockets.h"

#include <atomic>

/**
 * Structured event captured by an independent engine observation hook.
 */
struct FTickObservedEvent
{
    FString Hook;
    int32 Count = 1;
    FString Kind;
    int32 Frames = 0;
    FString Message;
    TSharedPtr<FJsonObject> Extra;

    TSharedPtr<FJsonObject> ToJsonObject() const;
};

/**
 * Scoped output-device observer capturing matching log entries into observed events.
 * Safe across UE 4.26 - 5.4 and OpenHarmony targets.
 */
class FScopedTickLogObserver final : public FOutputDevice
{
public:
    explicit FScopedTickLogObserver(
        ELogVerbosity::Type InMinVerbosity = ELogVerbosity::Error,
        const FString& InHookName = TEXT("FOutputDevice"));
    ~FScopedTickLogObserver() override;

    FScopedTickLogObserver(const FScopedTickLogObserver&) = delete;
    FScopedTickLogObserver& operator=(const FScopedTickLogObserver&) = delete;

    void Serialize(const TCHAR* Message, ELogVerbosity::Type Verbosity, const FName& Category) override;

    const TArray<FTickObservedEvent>& GetEvents() const { return CapturedEvents; }
    int32 GetCapturedCount() const { return CapturedEvents.Num(); }

private:
    ELogVerbosity::Type MinVerbosity;
    FString HookName;
    FCriticalSection EventLock;
    TArray<FTickObservedEvent> CapturedEvents;
    bool bRegistered = false;
};

/**
 * Execution context passed to registered TickRPC operation handlers on the game thread.
 */
struct FTickRpcContext
{
    FString Operation;
    TSharedPtr<FJsonObject> Args;
    TSharedPtr<FJsonObject> Context;
    FString ExpectedInput;
    bool bHasExpectedInput = false;
    FString Status = TEXT("COMPLETED");
    TSharedPtr<FJsonObject> ReturnData;
    TArray<FTickObservedEvent> ObservedEvents;

    FTickRpcContext();

    void RecordObservedEvent(
        const FString& Hook,
        int32 Count = 1,
        const FString& Kind = TEXT(""),
        int32 Frames = 0,
        const FString& Message = TEXT(""),
        TSharedPtr<FJsonObject> Extra = nullptr);
};

/**
 * Zero-dependency TickRPC TCP server compatible with UE 4.26 - 5.4 and OpenHarmony.
 * Uses a background blocking FRunnable socket reader and a single-atomic idle fast path on the ticker.
 */
class FTickRpcServer final : public FRunnable
{
public:
    static constexpr const TCHAR* ProtocolVersion = TEXT("tickrpc/v1");
    static constexpr int32 DefaultTcpPort = 15009;
    static constexpr int32 MaxFrameBytes = 4 * 1024 * 1024;
    static constexpr int32 InitialBufferBytes = 16 * 1024;

    using FSyncHandler = TFunction<void(FTickRpcContext&)>;
    using FEnsureReadyHandler = TFunction<TSharedPtr<FJsonObject>(const TSharedPtr<FJsonObject>&)>;
    using FDiagnosticSink = TFunction<void(const FString&)>;

    FTickRpcServer();
    ~FTickRpcServer() override;

    FTickRpcServer(const FTickRpcServer&) = delete;
    FTickRpcServer& operator=(const FTickRpcServer&) = delete;

    void Configure(
        const FString& InSessionId = TEXT(""),
        bool bInReady = true,
        TSharedPtr<FJsonObject> InMetadata = nullptr,
        FDiagnosticSink InDiagnosticSink = nullptr);

    void SetReady(bool bInReady);
    void SetEnsureReadyHandler(FEnsureReadyHandler InHandler);
    void RegisterOperation(const FString& Name, FSyncHandler Handler);

    bool Start(const FString& Host = TEXT("127.0.0.1"), int32 Port = DefaultTcpPort);
    void StopServer();

    int32 GetListeningPort() const { return ListeningPort; }
    bool IsRunning() const { return bRunning.load(std::memory_order_acquire); }
    bool IsQuiescing() const;

    // FRunnable interface
    uint32 Run() override;
    void Stop() override;

private:
    struct FPendingRequest
    {
        TSharedPtr<FJsonValue> RequestId;
        bool bHasId = false;
        FString Method;
        TSharedPtr<FJsonObject> Params;
        uint64 ConnectionId = 0;
    };

    class FClientReaderRunnable;
    friend class FClientReaderRunnable;

#if ENGINE_MAJOR_VERSION >= 5
    using FTickerHandle = FTSTicker::FDelegateHandle;
#else
    using FTickerHandle = FDelegateHandle;
#endif

    bool OnGameThreadTick(float DeltaTime);
    void DispatchRequest(const FPendingRequest& Request);
    void ReceiveClientLoop(FSocket* ClientSocket, uint64 ConnectionId);
    bool SendFrame(uint64 ConnectionId, const FString& JsonText);
    void SendResult(const FPendingRequest& Request, const TSharedPtr<FJsonObject>& ResultObj);
    void SendError(
        const FPendingRequest& Request,
        int32 Code,
        const FString& Message,
        const TSharedPtr<FJsonObject>& DataObj = nullptr,
        bool bAllowNullId = false);

    TSharedPtr<FJsonObject> BuildHelloPayload() const;
    TSharedPtr<FJsonObject> BuildCallResultPayload(
        const FTickRpcContext& Ctx,
        double StartedMonoMs,
        double CompletedMonoMs) const;
    void SignalCloseActiveClient();
    void ReapFinishedReaders();
    void EmitDiagnostic(const FString& Message) const;

    static double GetMonotonicMs();
    static FString SerializeJson(const TSharedPtr<FJsonObject>& Obj);

    FString SessionId;
    bool bReady = true;
    TSharedPtr<FJsonObject> HelloMetadata;
    FDiagnosticSink DiagnosticSink;
    FEnsureReadyHandler EnsureReadyHandler;
    TMap<FString, FSyncHandler> SyncHandlers;

    FSocket* ListenSocket = nullptr;
    FSocket* ActiveClientSocket = nullptr;
    uint64 NextConnectionId = 0;
    uint64 ActiveConnectionId = 0;
    FCriticalSection ClientSocketLock;
    FRunnableThread* AcceptThread = nullptr;
    TArray<TSharedPtr<FClientReaderRunnable, ESPMode::ThreadSafe>> ReaderSessions;
    FTickerHandle TickerHandle;
    TArray<FTickerHandle> TerminalTickerHandles;
    TSharedRef<std::atomic<bool>, ESPMode::ThreadSafe> ServerAliveFlag;

    TQueue<FPendingRequest, EQueueMode::Mpsc> InboundQueue;
    std::atomic<int32> PendingCount{ 0 };
    std::atomic<int32> ActiveAsyncCount{ 0 };
    std::atomic<bool> bRunning{ false };
    std::atomic<int32> ListeningPort{ 0 };
    std::atomic<double> QuiesceUntilMonoMs{ 0.0 };
};
