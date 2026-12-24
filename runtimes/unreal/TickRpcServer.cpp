#include "TickRpcServer.h"

#include "Dom/JsonValue.h"
#include "HAL/PlatformProcess.h"
#include "HAL/PlatformTime.h"
#include "IPAddress.h"
#include "Misc/CoreGlobals.h"
#include "Serialization/JsonReader.h"
#include "Serialization/JsonSerializer.h"
#include "Serialization/JsonWriter.h"
#include "SocketSubsystem.h"
#include "Templates/SharedPointer.h"

namespace
{
    constexpr int32 ErrParseError = -32700;
    constexpr int32 ErrInvalidRequest = -32600;
    constexpr int32 ErrMethodNotFound = -32601;
    constexpr int32 ErrInvalidParams = -32602;
    constexpr int32 ErrOperationFailed = -32000;
}

class FTickRpcServer::FClientReaderRunnable final : public FRunnable
{
public:
    FClientReaderRunnable(FTickRpcServer* InOwner, FSocket* InSocket, uint64 InConnectionId)
        : Owner(InOwner)
        , Socket(InSocket)
        , ConnectionId(InConnectionId)
    {
    }

    uint32 Run() override
    {
        Owner->ReceiveClientLoop(Socket, ConnectionId);
        DestroySocketAfterLoop();
        bFinished.store(true, std::memory_order_release);
        return 0;
    }

    void RequestClose()
    {
        FScopeLock Guard(&SocketLifecycleLock);
        if (Socket != nullptr && !bClosed)
        {
            bClosed = true;
            Socket->Shutdown(ESocketShutdownMode::ReadWrite);
            Socket->Close();
        }
    }

    void DestroySocketAfterLoop()
    {
        FSocket* ToDestroy = nullptr;
        {
            FScopeLock Guard(&SocketLifecycleLock);
            if (Socket != nullptr)
            {
                if (!bClosed)
                {
                    bClosed = true;
                    Socket->Close();
                }
                ToDestroy = Socket;
                Socket = nullptr;
            }
        }
        if (ToDestroy != nullptr)
        {
            ISocketSubsystem* SocketSub = ISocketSubsystem::Get(PLATFORM_SOCKETSUBSYSTEM);
            if (SocketSub != nullptr)
            {
                SocketSub->DestroySocket(ToDestroy);
            }
        }
    }

    bool IsFinished() const
    {
        return bFinished.load(std::memory_order_acquire);
    }

    FRunnableThread* Thread = nullptr;

private:
    FTickRpcServer* Owner = nullptr;
    FSocket* Socket = nullptr;
    uint64 ConnectionId = 0;
    FCriticalSection SocketLifecycleLock;
    bool bClosed = false;
    std::atomic<bool> bFinished{ false };
};

TSharedPtr<FJsonObject> FTickObservedEvent::ToJsonObject() const
{
    TSharedPtr<FJsonObject> Obj = MakeShared<FJsonObject>();
    Obj->SetStringField(TEXT("hook"), Hook);
    Obj->SetNumberField(TEXT("count"), Count);
    Obj->SetStringField(TEXT("kind"), Kind);
    Obj->SetNumberField(TEXT("frames"), Frames);
    Obj->SetStringField(TEXT("message"), Message);
    Obj->SetObjectField(TEXT("extra"), Extra.IsValid() ? Extra : MakeShared<FJsonObject>());
    return Obj;
}

FScopedTickLogObserver::FScopedTickLogObserver(
    ELogVerbosity::Type InMinVerbosity,
    const FString& InHookName)
    : MinVerbosity(InMinVerbosity)
    , HookName(InHookName)
{
    if (GLog != nullptr)
    {
        GLog->AddOutputDevice(this);
        bRegistered = true;
    }
}

FScopedTickLogObserver::~FScopedTickLogObserver()
{
    if (bRegistered && GLog != nullptr)
    {
        GLog->RemoveOutputDevice(this);
        bRegistered = false;
    }
}

void FScopedTickLogObserver::Serialize(
    const TCHAR* Message,
    ELogVerbosity::Type Verbosity,
    const FName& Category)
{
    const ELogVerbosity::Type Masked = static_cast<ELogVerbosity::Type>(Verbosity & ELogVerbosity::VerbosityMask);
    if (Masked > MinVerbosity)
    {
        return;
    }

    FTickObservedEvent Event;
    Event.Hook = HookName;
    Event.Count = 1;
    Event.Kind = ::ToString(Masked);
    Event.Frames = 0;
    Event.Message = Message != nullptr ? FString(Message) : FString();
    Event.Extra = MakeShared<FJsonObject>();
    Event.Extra->SetStringField(TEXT("category"), Category.ToString());

    FScopeLock Guard(&EventLock);
    CapturedEvents.Add(MoveTemp(Event));
}

FTickRpcContext::FTickRpcContext()
    : Args(MakeShared<FJsonObject>())
    , Context(MakeShared<FJsonObject>())
    , ReturnData(MakeShared<FJsonObject>())
{
}

void FTickRpcContext::RecordObservedEvent(
    const FString& Hook,
    int32 Count,
    const FString& Kind,
    int32 Frames,
    const FString& Message,
    TSharedPtr<FJsonObject> Extra)
{
    FTickObservedEvent Event;
    Event.Hook = Hook;
    Event.Count = Count;
    Event.Kind = Kind;
    Event.Frames = Frames;
    Event.Message = Message;
    Event.Extra = Extra.IsValid() ? Extra : MakeShared<FJsonObject>();
    ObservedEvents.Add(MoveTemp(Event));
}

FTickRpcServer::FTickRpcServer()
    : HelloMetadata(MakeShared<FJsonObject>())
    , ServerAliveFlag(MakeShared<std::atomic<bool>, ESPMode::ThreadSafe>(false))
{
}

FTickRpcServer::~FTickRpcServer()
{
    StopServer();
}

void FTickRpcServer::Configure(
    const FString& InSessionId,
    bool bInReady,
    TSharedPtr<FJsonObject> InMetadata,
    FDiagnosticSink InDiagnosticSink)
{
    SessionId = InSessionId;
    bReady = bInReady;
    HelloMetadata = InMetadata.IsValid() ? InMetadata : MakeShared<FJsonObject>();
    DiagnosticSink = MoveTemp(InDiagnosticSink);
}

void FTickRpcServer::SetReady(bool bInReady)
{
    bReady = bInReady;
}

void FTickRpcServer::SetEnsureReadyHandler(FEnsureReadyHandler InHandler)
{
    EnsureReadyHandler = MoveTemp(InHandler);
}

void FTickRpcServer::RegisterOperation(const FString& Name, FSyncHandler Handler)
{
    if (!Name.IsEmpty() && Handler)
    {
        SyncHandlers.Add(Name, MoveTemp(Handler));
    }
}

bool FTickRpcServer::Start(const FString& Host, int32 Port)
{
    StopServer();

    ISocketSubsystem* SocketSub = ISocketSubsystem::Get(PLATFORM_SOCKETSUBSYSTEM);
    if (SocketSub == nullptr)
    {
        EmitDiagnostic(TEXT("Socket subsystem unavailable."));
        return false;
    }

    TSharedRef<FInternetAddr> BindAddr = SocketSub->CreateInternetAddr();
    bool bValidIp = false;
    const FString EffectiveHost = Host.IsEmpty() ? TEXT("127.0.0.1") : Host;
    BindAddr->SetIp(*EffectiveHost, bValidIp);
    if (!bValidIp)
    {
        EmitDiagnostic(FString::Printf(TEXT("Invalid bind IP address: %s"), *EffectiveHost));
        return false;
    }
    BindAddr->SetPort(Port);

    ListenSocket = SocketSub->CreateSocket(NAME_Stream, TEXT("TickRpcListen"), BindAddr->GetProtocolType());
    if (ListenSocket == nullptr)
    {
        EmitDiagnostic(TEXT("Failed to allocate TCP listen socket."));
        return false;
    }
    ListenSocket->SetReuseAddr(true);
    ListenSocket->SetNoDelay(true);
    ListenSocket->SetNonBlocking(false);

    if (!ListenSocket->Bind(*BindAddr) || !ListenSocket->Listen(4))
    {
        SocketSub->DestroySocket(ListenSocket);
        ListenSocket = nullptr;
        EmitDiagnostic(FString::Printf(TEXT("Failed to bind/listen on %s:%d"), *EffectiveHost, Port));
        return false;
    }

    TSharedRef<FInternetAddr> LocalAddr = SocketSub->CreateInternetAddr();
    ListenSocket->GetAddress(*LocalAddr);
    ListeningPort.store(LocalAddr->GetPort(), std::memory_order_release);

    ServerAliveFlag = MakeShared<std::atomic<bool>, ESPMode::ThreadSafe>(true);
    bRunning.store(true, std::memory_order_release);

    FTickerDelegate TickDelegate = FTickerDelegate::CreateRaw(this, &FTickRpcServer::OnGameThreadTick);
#if ENGINE_MAJOR_VERSION >= 5
    TickerHandle = FTSTicker::GetCoreTicker().AddTicker(TickDelegate, 0.0f);
#else
    TickerHandle = FTicker::GetCoreTicker().AddTicker(TickDelegate, 0.0f);
#endif

    AcceptThread = FRunnableThread::Create(this, TEXT("TickRpc-Accept"), 0, TPri_Normal);
    if (AcceptThread == nullptr)
    {
        StopServer();
        EmitDiagnostic(TEXT("Failed to create accept thread."));
        return false;
    }
    EmitDiagnostic(FString::Printf(TEXT("LISTENING tcp://%s:%d"), *EffectiveHost, ListeningPort.load()));
    return true;
}

void FTickRpcServer::StopServer()
{
    ServerAliveFlag->store(false, std::memory_order_release);
    bool bHasReaders = false;
    {
        FScopeLock Guard(&ClientSocketLock);
        bHasReaders = ReaderSessions.Num() > 0;
    }
    if (!bRunning.exchange(false, std::memory_order_acq_rel)
        && ListenSocket == nullptr
        && AcceptThread == nullptr
        && !TickerHandle.IsValid()
        && !bHasReaders
        && TerminalTickerHandles.Num() == 0)
    {
        return;
    }

#if ENGINE_MAJOR_VERSION >= 5
    if (TickerHandle.IsValid())
    {
        FTSTicker::GetCoreTicker().RemoveTicker(TickerHandle);
        TickerHandle.Reset();
    }
    for (FTickerHandle& DelayedHandle : TerminalTickerHandles)
    {
        if (DelayedHandle.IsValid())
        {
            FTSTicker::GetCoreTicker().RemoveTicker(DelayedHandle);
        }
    }
#else
    if (TickerHandle.IsValid())
    {
        FTicker::GetCoreTicker().RemoveTicker(TickerHandle);
        TickerHandle.Reset();
    }
    for (FTickerHandle& DelayedHandle : TerminalTickerHandles)
    {
        if (DelayedHandle.IsValid())
        {
            FTicker::GetCoreTicker().RemoveTicker(DelayedHandle);
        }
    }
#endif
    TerminalTickerHandles.Empty();
    ActiveAsyncCount.store(0, std::memory_order_release);

    if (AcceptThread != nullptr)
    {
        AcceptThread->WaitForCompletion();
        delete AcceptThread;
        AcceptThread = nullptr;
    }

    if (ListenSocket != nullptr)
    {
        ListenSocket->Close();
        ISocketSubsystem* SocketSub = ISocketSubsystem::Get(PLATFORM_SOCKETSUBSYSTEM);
        if (SocketSub != nullptr)
        {
            SocketSub->DestroySocket(ListenSocket);
        }
        ListenSocket = nullptr;
    }
    ListeningPort.store(0, std::memory_order_release);

    SignalCloseActiveClient();

    TArray<TSharedPtr<FClientReaderRunnable, ESPMode::ThreadSafe>> ReadersToJoin;
    {
        FScopeLock Guard(&ClientSocketLock);
        ActiveClientSocket = nullptr;
        ActiveConnectionId = 0;
        ReadersToJoin = MoveTemp(ReaderSessions);
        ReaderSessions.Empty();
    }
    for (TSharedPtr<FClientReaderRunnable, ESPMode::ThreadSafe>& Reader : ReadersToJoin)
    {
        if (Reader.IsValid())
        {
            Reader->RequestClose();
            if (Reader->Thread != nullptr)
            {
                Reader->Thread->WaitForCompletion();
                delete Reader->Thread;
                Reader->Thread = nullptr;
            }
        }
    }
}

void FTickRpcServer::Stop()
{
    bRunning.store(false, std::memory_order_release);
}

bool FTickRpcServer::IsQuiescing() const
{
    return GetMonotonicMs() < QuiesceUntilMonoMs.load(std::memory_order_acquire);
}

uint32 FTickRpcServer::Run()
{
    while (bRunning.load(std::memory_order_acquire))
    {
        ReapFinishedReaders();
        if (ListenSocket == nullptr)
        {
            break;
        }
        bool bHasPending = false;
        if (!ListenSocket->WaitForPendingConnection(bHasPending, FTimespan::FromMilliseconds(200)))
        {
            continue;
        }
        if (!bHasPending)
        {
            continue;
        }

        FSocket* ClientSocket = ListenSocket->Accept(TEXT("TickRpcClient"));
        if (ClientSocket == nullptr)
        {
            continue;
        }
        ClientSocket->SetNoDelay(true);
        ClientSocket->SetNonBlocking(false);

        TSharedPtr<FClientReaderRunnable, ESPMode::ThreadSafe> FailedReader;
        {
            FScopeLock Guard(&ClientSocketLock);
            if (!bRunning.load(std::memory_order_acquire))
            {
                FailedReader = MakeShared<FClientReaderRunnable, ESPMode::ThreadSafe>(this, ClientSocket, 0);
            }
            else
            {
                ActiveConnectionId = 0;
                ActiveClientSocket = nullptr;
                for (const TSharedPtr<FClientReaderRunnable, ESPMode::ThreadSafe>& Existing : ReaderSessions)
                {
                    if (Existing.IsValid())
                    {
                        Existing->RequestClose();
                    }
                }

                const uint64 ConnectionId = ++NextConnectionId;
                TSharedPtr<FClientReaderRunnable, ESPMode::ThreadSafe> Reader =
                    MakeShared<FClientReaderRunnable, ESPMode::ThreadSafe>(this, ClientSocket, ConnectionId);
                const FString ThreadName = FString::Printf(
                    TEXT("TickRpc-Recv-%llu"),
                    static_cast<unsigned long long>(ConnectionId));
                Reader->Thread = FRunnableThread::Create(Reader.Get(), *ThreadName, 0, TPri_Normal);
                if (Reader->Thread != nullptr)
                {
                    ActiveClientSocket = ClientSocket;
                    ActiveConnectionId = ConnectionId;
                    ReaderSessions.Add(MoveTemp(Reader));
                }
                else
                {
                    FailedReader = MoveTemp(Reader);
                }
            }
        }

        if (FailedReader.IsValid())
        {
            FailedReader->DestroySocketAfterLoop();
        }
    }
    return 0;
}

void FTickRpcServer::ReceiveClientLoop(FSocket* ClientSocket, uint64 ConnectionId)
{
    TArray<uint8> Buffer;
    Buffer.SetNumUninitialized(InitialBufferBytes);
    int32 Buffered = 0;

    while (bRunning.load(std::memory_order_acquire))
    {
        if (Buffered < 4)
        {
            int32 BytesRead = 0;
            const bool bOk = ClientSocket->Recv(
                Buffer.GetData() + Buffered,
                Buffer.Num() - Buffered,
                BytesRead,
                ESocketReceiveFlags::None);
            if (!bOk || BytesRead <= 0)
            {
                break;
            }
            Buffered += BytesRead;
            continue;
        }

        const int32 FrameLength = (static_cast<int32>(Buffer[0]) << 24)
            | (static_cast<int32>(Buffer[1]) << 16)
            | (static_cast<int32>(Buffer[2]) << 8)
            | static_cast<int32>(Buffer[3]);

        if (FrameLength <= 0 || FrameLength > MaxFrameBytes)
        {
            EmitDiagnostic(FString::Printf(TEXT("Invalid incoming frame length: %d"), FrameLength));
            break;
        }

        const int32 TotalNeeded = 4 + FrameLength;
        if (TotalNeeded > Buffer.Num())
        {
            Buffer.SetNumUninitialized(FMath::Max(TotalNeeded, Buffer.Num() * 2));
        }

        bool bBodyComplete = true;
        while (Buffered < TotalNeeded)
        {
            int32 BytesRead = 0;
            const bool bOk = ClientSocket->Recv(
                Buffer.GetData() + Buffered,
                Buffer.Num() - Buffered,
                BytesRead,
                ESocketReceiveFlags::None);
            if (!bOk || BytesRead <= 0)
            {
                bBodyComplete = false;
                break;
            }
            Buffered += BytesRead;
        }
        if (!bBodyComplete)
        {
            break;
        }

        FUTF8ToTCHAR Converter(reinterpret_cast<const ANSICHAR*>(Buffer.GetData() + 4), FrameLength);
        const FString JsonText(Converter.Length(), Converter.Get());

        const int32 Remaining = Buffered - TotalNeeded;
        if (Remaining > 0)
        {
            FMemory::Memmove(Buffer.GetData(), Buffer.GetData() + TotalNeeded, Remaining);
        }
        Buffered = Remaining;

        TSharedPtr<FJsonValue> RootValue;
        TSharedRef<TJsonReader<>> Reader = TJsonReaderFactory<>::Create(JsonText);
        if (!FJsonSerializer::Deserialize(Reader, RootValue) || !RootValue.IsValid())
        {
            FPendingRequest BadReq;
            BadReq.ConnectionId = ConnectionId;
            SendError(BadReq, ErrParseError, TEXT("Parse error"), nullptr, true);
            continue;
        }

        if (RootValue->Type != EJson::Object)
        {
            FPendingRequest BadReq;
            BadReq.ConnectionId = ConnectionId;
            SendError(BadReq, ErrInvalidRequest, TEXT("JSON-RPC request must be a JSON object"), nullptr, true);
            continue;
        }

        TSharedPtr<FJsonObject> Parsed = RootValue->AsObject();
        if (!Parsed.IsValid())
        {
            FPendingRequest BadReq;
            BadReq.ConnectionId = ConnectionId;
            SendError(BadReq, ErrInvalidRequest, TEXT("JSON-RPC request must be a JSON object"), nullptr, true);
            continue;
        }

        TSharedPtr<FJsonValue> RawId = Parsed->TryGetField(TEXT("id"));
        const bool bHasId = RawId.IsValid();
        if (bHasId
            && RawId->Type != EJson::String
            && RawId->Type != EJson::Number
            && RawId->Type != EJson::Null)
        {
            FPendingRequest BadIdReq;
            BadIdReq.ConnectionId = ConnectionId;
            SendError(BadIdReq, ErrInvalidRequest, TEXT("Invalid JSON-RPC id"), nullptr, true);
            continue;
        }

        FString Method;
        if (!Parsed->TryGetStringField(TEXT("method"), Method) || Method.IsEmpty())
        {
            FPendingRequest MissingMethodReq;
            MissingMethodReq.ConnectionId = ConnectionId;
            MissingMethodReq.bHasId = bHasId;
            MissingMethodReq.RequestId = RawId;
            SendError(MissingMethodReq, ErrInvalidRequest, TEXT("Missing or invalid JSON-RPC 'method'"), nullptr, true);
            continue;
        }

        TSharedPtr<FJsonObject> ParamsObj;
        TSharedPtr<FJsonValue> RawParamsField = Parsed->TryGetField(TEXT("params"));
        if (!RawParamsField.IsValid() || RawParamsField->Type == EJson::Null)
        {
            ParamsObj = MakeShared<FJsonObject>();
        }
        else if (RawParamsField->Type == EJson::Object)
        {
            ParamsObj = RawParamsField->AsObject();
        }
        else
        {
            if (bHasId)
            {
                FPendingRequest BadParamsReq;
                BadParamsReq.ConnectionId = ConnectionId;
                BadParamsReq.bHasId = true;
                BadParamsReq.RequestId = RawId;
                SendError(BadParamsReq, ErrInvalidParams, TEXT("params must be a JSON object"));
            }
            continue;
        }

        FPendingRequest Req;
        Req.Method = MoveTemp(Method);
        Req.bHasId = bHasId;
        Req.RequestId = RawId;
        Req.Params = MoveTemp(ParamsObj);
        Req.ConnectionId = ConnectionId;

        PendingCount.fetch_add(1, std::memory_order_relaxed);
        InboundQueue.Enqueue(MoveTemp(Req));
    }

    FScopeLock Guard(&ClientSocketLock);
    if (ActiveClientSocket == ClientSocket && ActiveConnectionId == ConnectionId)
    {
        ActiveClientSocket = nullptr;
        ActiveConnectionId = 0;
    }
}

bool FTickRpcServer::OnGameThreadTick(float DeltaTime)
{
    if (PendingCount.load(std::memory_order_acquire) == 0
        && ActiveAsyncCount.load(std::memory_order_acquire) == 0)
    {
        return true;
    }

    FPendingRequest Req;
    while (InboundQueue.Dequeue(Req))
    {
        PendingCount.fetch_sub(1, std::memory_order_acq_rel);
        DispatchRequest(Req);
    }
    return true;
}

void FTickRpcServer::DispatchRequest(const FPendingRequest& Request)
{
    if (Request.Method == TEXT("rpc.hello"))
    {
        SendResult(Request, BuildHelloPayload());
        return;
    }

    if (Request.Method == TEXT("rpc.ensure_ready"))
    {
        const TSharedPtr<FJsonObject>* ConfigObj = nullptr;
        TSharedPtr<FJsonObject> Config = (Request.Params.IsValid()
            && Request.Params->TryGetObjectField(TEXT("config"), ConfigObj)
            && ConfigObj != nullptr)
            ? *ConfigObj
            : MakeShared<FJsonObject>();

        if (EnsureReadyHandler)
        {
            TSharedPtr<FJsonObject> RawResult = EnsureReadyHandler(Config);
            TSharedPtr<FJsonObject> Result = RawResult.IsValid() ? RawResult : MakeShared<FJsonObject>();
            TSharedPtr<FJsonValue> ReadyField = Result->TryGetField(TEXT("ready"));
            if (ReadyField.IsValid() && ReadyField->Type == EJson::Boolean)
            {
                bReady = ReadyField->AsBool();
            }
            else if (!ReadyField.IsValid() || ReadyField->Type == EJson::Null)
            {
                bReady = true;
                Result->SetBoolField(TEXT("ready"), true);
            }
            SendResult(Request, Result);
        }
        else
        {
            TSharedPtr<FJsonObject> Result = MakeShared<FJsonObject>();
            Result->SetBoolField(TEXT("ready"), bReady);
            Result->SetStringField(TEXT("protocol"), ProtocolVersion);
            Result->SetStringField(TEXT("session_id"), SessionId);
            Result->SetNumberField(TEXT("pid"), static_cast<double>(FPlatformProcess::GetCurrentProcessId()));
            SendResult(Request, Result);
        }
        return;
    }

    if (Request.Method == TEXT("rpc.quiesce"))
    {
        int32 DurationMs = 0;
        if (Request.Params.IsValid())
        {
            Request.Params->TryGetNumberField(TEXT("duration_ms"), DurationMs);
        }
        const double UntilMs = GetMonotonicMs() + static_cast<double>(FMath::Max(0, DurationMs));
        if (UntilMs > QuiesceUntilMonoMs.load(std::memory_order_acquire))
        {
            QuiesceUntilMonoMs.store(UntilMs, std::memory_order_release);
        }
        TSharedPtr<FJsonObject> Result = MakeShared<FJsonObject>();
        Result->SetStringField(TEXT("status"), TEXT("QUIESCED"));
        Result->SetNumberField(TEXT("duration_ms"), DurationMs);
        Result->SetNumberField(TEXT("until_mono_ms"), UntilMs);
        SendResult(Request, Result);
        return;
    }

    if (Request.Method == TEXT("rpc.call"))
    {
        FString OpName;
        if (!Request.Params.IsValid() || !Request.Params->TryGetStringField(TEXT("operation"), OpName) || OpName.IsEmpty())
        {
            SendError(Request, ErrInvalidParams, TEXT("Missing required parameter 'operation'"));
            return;
        }
        const FSyncHandler* Handler = SyncHandlers.Find(OpName);
        if (Handler == nullptr || !(*Handler))
        {
            SendError(Request, ErrMethodNotFound, FString::Printf(TEXT("Unknown operation: %s"), *OpName));
            return;
        }

        FTickRpcContext Ctx;
        Ctx.Operation = OpName;
        const TSharedPtr<FJsonObject>* RawArgs = nullptr;
        if (Request.Params->TryGetObjectField(TEXT("args"), RawArgs) && RawArgs != nullptr)
        {
            Ctx.Args = *RawArgs;
        }
        const TSharedPtr<FJsonObject>* RawCtx = nullptr;
        if (Request.Params->TryGetObjectField(TEXT("context"), RawCtx) && RawCtx != nullptr)
        {
            Ctx.Context = *RawCtx;
        }

        const double StartedMs = GetMonotonicMs();
        (*Handler)(Ctx);
        const double CompletedMs = GetMonotonicMs();
        SendResult(Request, BuildCallResultPayload(Ctx, StartedMs, CompletedMs));
        return;
    }

    if (Request.Method == TEXT("rpc.schedule_terminal"))
    {
        FString OpName;
        if (!Request.Params.IsValid() || !Request.Params->TryGetStringField(TEXT("operation"), OpName) || OpName.IsEmpty())
        {
            SendError(Request, ErrInvalidParams, TEXT("Missing required parameter 'operation'"));
            return;
        }
        const FSyncHandler* Handler = SyncHandlers.Find(OpName);
        if (Handler == nullptr || !(*Handler))
        {
            SendError(Request, ErrMethodNotFound, FString::Printf(TEXT("Unknown operation: %s"), *OpName));
            return;
        }

        int32 DelayMs = 20;
        Request.Params->TryGetNumberField(TEXT("delay_ms"), DelayMs);
        DelayMs = FMath::Max(0, DelayMs);

        TSharedPtr<FJsonObject> Ack = MakeShared<FJsonObject>();
        Ack->SetStringField(TEXT("status"), TEXT("TRIGGER_SCHEDULED"));
        Ack->SetStringField(TEXT("operation"), OpName);
        Ack->SetNumberField(TEXT("pid"), static_cast<double>(FPlatformProcess::GetCurrentProcessId()));
        Ack->SetNumberField(TEXT("delay_ms"), DelayMs);
        TSharedPtr<FJsonObject> Meta = MakeShared<FJsonObject>();
        Meta->SetStringField(TEXT("session_id"), SessionId);
        Ack->SetObjectField(TEXT("metadata"), Meta);

        // Phase 1: send pre-confirmation before scheduling the delayed terminal operation.
        SendResult(Request, Ack);

        FTickRpcContext Ctx;
        Ctx.Operation = OpName;
        const TSharedPtr<FJsonObject>* RawArgs = nullptr;
        if (Request.Params->TryGetObjectField(TEXT("args"), RawArgs) && RawArgs != nullptr)
        {
            Ctx.Args = *RawArgs;
        }
        const TSharedPtr<FJsonObject>* RawCtx = nullptr;
        if (Request.Params->TryGetObjectField(TEXT("context"), RawCtx) && RawCtx != nullptr)
        {
            Ctx.Context = *RawCtx;
        }

        FSyncHandler HandlerCopy = *Handler;
        TSharedRef<std::atomic<bool>, ESPMode::ThreadSafe> AliveFlag = ServerAliveFlag;
        ActiveAsyncCount.fetch_add(1, std::memory_order_release);
        FTickerDelegate DelayDelegate = FTickerDelegate::CreateLambda([this, AliveFlag, HandlerCopy, Ctx](float) mutable
        {
            if (!AliveFlag->load(std::memory_order_acquire))
            {
                return false;
            }
            HandlerCopy(Ctx);
            if (AliveFlag->load(std::memory_order_acquire))
            {
                ActiveAsyncCount.fetch_sub(1, std::memory_order_acq_rel);
                SignalCloseActiveClient();
            }
            return false;
        });
#if ENGINE_MAJOR_VERSION >= 5
        FTickerHandle DelayedHandle = FTSTicker::GetCoreTicker().AddTicker(DelayDelegate, static_cast<float>(DelayMs) / 1000.0f);
#else
        FTickerHandle DelayedHandle = FTicker::GetCoreTicker().AddTicker(DelayDelegate, static_cast<float>(DelayMs) / 1000.0f);
#endif
        TerminalTickerHandles.Add(DelayedHandle);
        return;
    }

    SendError(Request, ErrMethodNotFound, FString::Printf(TEXT("Unknown RPC method: %s"), *Request.Method));
}

bool FTickRpcServer::SendFrame(uint64 ConnectionId, const FString& JsonText)
{
    if (ConnectionId == 0 || !bRunning.load(std::memory_order_acquire))
    {
        return false;
    }
    FTCHARToUTF8 Utf8(*JsonText);
    const int32 BodyLen = Utf8.Length();
    if (BodyLen <= 0 || BodyLen > MaxFrameBytes)
    {
        return false;
    }

    uint8 Header[4];
    Header[0] = static_cast<uint8>((BodyLen >> 24) & 0xFF);
    Header[1] = static_cast<uint8>((BodyLen >> 16) & 0xFF);
    Header[2] = static_cast<uint8>((BodyLen >> 8) & 0xFF);
    Header[3] = static_cast<uint8>(BodyLen & 0xFF);

    FScopeLock Guard(&ClientSocketLock);
    if (ActiveClientSocket == nullptr || ActiveConnectionId != ConnectionId)
    {
        return false;
    }
    int32 Sent = 0;
    if (!ActiveClientSocket->Send(Header, 4, Sent) || Sent != 4)
    {
        return false;
    }
    int32 TotalSent = 0;
    const uint8* RawBody = reinterpret_cast<const uint8*>(Utf8.Get());
    while (TotalSent < BodyLen)
    {
        int32 ChunkSent = 0;
        if (!ActiveClientSocket->Send(RawBody + TotalSent, BodyLen - TotalSent, ChunkSent) || ChunkSent <= 0)
        {
            return false;
        }
        TotalSent += ChunkSent;
    }
    return true;
}

void FTickRpcServer::SendResult(const FPendingRequest& Request, const TSharedPtr<FJsonObject>& ResultObj)
{
    if (!Request.bHasId || Request.ConnectionId == 0)
    {
        return;
    }
    TSharedPtr<FJsonValue> IdVal = Request.RequestId.IsValid()
        ? Request.RequestId
        : MakeShared<FJsonValueNull>();
    TSharedPtr<FJsonObject> Envelope = MakeShared<FJsonObject>();
    Envelope->SetStringField(TEXT("jsonrpc"), TEXT("2.0"));
    Envelope->SetField(TEXT("id"), IdVal);
    Envelope->SetObjectField(TEXT("result"), ResultObj.IsValid() ? ResultObj : MakeShared<FJsonObject>());
    SendFrame(Request.ConnectionId, SerializeJson(Envelope));
}

void FTickRpcServer::SendError(
    const FPendingRequest& Request,
    int32 Code,
    const FString& Message,
    const TSharedPtr<FJsonObject>& DataObj,
    bool bAllowNullId)
{
    if (Request.ConnectionId == 0 || (!Request.bHasId && !bAllowNullId))
    {
        return;
    }
    TSharedPtr<FJsonValue> IdVal = (Request.bHasId && Request.RequestId.IsValid())
        ? Request.RequestId
        : MakeShared<FJsonValueNull>();
    TSharedPtr<FJsonObject> ErrObj = MakeShared<FJsonObject>();
    ErrObj->SetNumberField(TEXT("code"), Code);
    ErrObj->SetStringField(TEXT("message"), Message);
    if (DataObj.IsValid())
    {
        ErrObj->SetObjectField(TEXT("data"), DataObj);
    }
    TSharedPtr<FJsonObject> Envelope = MakeShared<FJsonObject>();
    Envelope->SetStringField(TEXT("jsonrpc"), TEXT("2.0"));
    Envelope->SetField(TEXT("id"), IdVal);
    Envelope->SetObjectField(TEXT("error"), ErrObj);
    SendFrame(Request.ConnectionId, SerializeJson(Envelope));
}

TSharedPtr<FJsonObject> FTickRpcServer::BuildHelloPayload() const
{
    TArray<TSharedPtr<FJsonValue>> Ops;
    for (const auto& Pair : SyncHandlers)
    {
        Ops.Add(MakeShared<FJsonValueString>(Pair.Key));
    }
    TSharedPtr<FJsonObject> Hello = MakeShared<FJsonObject>();
    Hello->SetStringField(TEXT("protocol"), ProtocolVersion);
    Hello->SetStringField(TEXT("engine"), TEXT("unreal"));
    Hello->SetStringField(
        TEXT("engine_version"),
        FString::Printf(TEXT("%d.%d.%d"), ENGINE_MAJOR_VERSION, ENGINE_MINOR_VERSION, ENGINE_PATCH_VERSION));
    Hello->SetStringField(TEXT("platform"), FPlatformProperties::IniPlatformName());
    Hello->SetStringField(TEXT("session_id"), SessionId);
    Hello->SetNumberField(TEXT("pid"), static_cast<double>(FPlatformProcess::GetCurrentProcessId()));
    Hello->SetBoolField(TEXT("ready"), bReady);
    Hello->SetArrayField(TEXT("operations"), Ops);
    Hello->SetObjectField(TEXT("metadata"), HelloMetadata.IsValid() ? HelloMetadata : MakeShared<FJsonObject>());
    return Hello;
}

TSharedPtr<FJsonObject> FTickRpcServer::BuildCallResultPayload(
    const FTickRpcContext& Ctx,
    double StartedMonoMs,
    double CompletedMonoMs) const
{
    TArray<TSharedPtr<FJsonValue>> Events;
    for (const FTickObservedEvent& Event : Ctx.ObservedEvents)
    {
        Events.Add(MakeShared<FJsonValueObject>(Event.ToJsonObject()));
    }
    TSharedPtr<FJsonObject> Result = MakeShared<FJsonObject>();
    Result->SetStringField(TEXT("status"), Ctx.Status);
    Result->SetStringField(TEXT("operation"), Ctx.Operation);
    Result->SetNumberField(TEXT("started_mono_ms"), StartedMonoMs);
    Result->SetNumberField(TEXT("completed_mono_ms"), CompletedMonoMs);
    if (Ctx.bHasExpectedInput)
    {
        Result->SetStringField(TEXT("expected_input"), Ctx.ExpectedInput);
    }
    else
    {
        Result->SetField(TEXT("expected_input"), MakeShared<FJsonValueNull>());
    }
    Result->SetArrayField(TEXT("observed_events"), Events);
    Result->SetObjectField(TEXT("return_data"), Ctx.ReturnData.IsValid() ? Ctx.ReturnData : MakeShared<FJsonObject>());
    return Result;
}

void FTickRpcServer::SignalCloseActiveClient()
{
    FScopeLock Guard(&ClientSocketLock);
    ActiveConnectionId = 0;
    ActiveClientSocket = nullptr;
    for (const TSharedPtr<FClientReaderRunnable, ESPMode::ThreadSafe>& Reader : ReaderSessions)
    {
        if (Reader.IsValid())
        {
            Reader->RequestClose();
        }
    }
}

void FTickRpcServer::ReapFinishedReaders()
{
    TArray<TSharedPtr<FClientReaderRunnable, ESPMode::ThreadSafe>> Finished;
    {
        FScopeLock Guard(&ClientSocketLock);
        for (int32 Index = ReaderSessions.Num() - 1; Index >= 0; --Index)
        {
            if (ReaderSessions[Index].IsValid() && ReaderSessions[Index]->IsFinished())
            {
                Finished.Add(ReaderSessions[Index]);
                ReaderSessions.RemoveAtSwap(Index);
            }
        }
    }
    for (TSharedPtr<FClientReaderRunnable, ESPMode::ThreadSafe>& Reader : Finished)
    {
        if (Reader.IsValid() && Reader->Thread != nullptr)
        {
            Reader->Thread->WaitForCompletion();
            delete Reader->Thread;
            Reader->Thread = nullptr;
        }
    }
}

void FTickRpcServer::EmitDiagnostic(const FString& Message) const
{
    if (DiagnosticSink)
    {
        DiagnosticSink(Message);
    }
}

double FTickRpcServer::GetMonotonicMs()
{
    return FPlatformTime::Seconds() * 1000.0;
}

FString FTickRpcServer::SerializeJson(const TSharedPtr<FJsonObject>& Obj)
{
    FString Out;
    TSharedRef<TJsonWriter<TCHAR, TCondensedJsonPrintPolicy<TCHAR>>> Writer =
        TJsonWriterFactory<TCHAR, TCondensedJsonPrintPolicy<TCHAR>>::Create(&Out);
    FJsonSerializer::Serialize(Obj.ToSharedRef(), Writer);
    return Out;
}
