(* THE PROMISE OF THIS FILE: STATIC, OR A COMPILER WARNING. Read this before you change the file.

Effectful code runs in one of two modes, with the same results:
- Static: the compiler makes one state machine from the code and its handlers. This is the fast mode.
- Dynamic: closures (module DynamicCode). This mode is much slower and allocates much more memory.

The promise: code that runs through `compile`, `withHandler { ... }`, `start`, `startThen`, `startBounded`,
`runToEnd` or `defer` is static, or the F# compiler gives warning FS3511 where the code runs. The functions with
`Dynamic` in the name (`compileDynamic`, `startDynamic`, `startBoundedDynamic`, `runToEndDynamic`, `deferDynamic`)
are the only way to get the dynamic mode without a warning. A user must never get the dynamic mode and not know it.

HOW THE COMPILER SELECTS THE MODE
The compiler finds `if __useResumableCode then A else B` after it inlines and optimises the caller:
1. A is `__stateMachine ...`, and the compiler can reduce all the code in A: the result is a state machine.
2. A is `__stateMachine ...`, and the compiler cannot reduce the code: the result is B, with FS3511.
3. A is a different expression, for example a lambda or a function call: the result is B, with NO warning.
Case 3 breaks the promise, thus only `compile`, `start`, `startThen`, `startBounded`, `runToEnd` and `defer`
contain `__stateMachine`, and A is `__stateMachine` itself.
`addHandler` and `Bind` also contain the test, with an A that is not `__stateMachine`. That is correct:
in a state machine the compiler keeps A, and in closures it keeps B. Those tests do not select the mode.

"Reduce" means that the compiler replaces each value of type EffectfulCode<_>, and each function that
returns one, with its definition. It can do this only for a definition that it sees at the place of the
run: an `inline` function, a lambda, or a `let` directly before the test. A parameter, a field, a value
of a module, the result of a function that is not `inline`, or a `let` outside a closure has no
definition there. Each of these gives case 2, which is the warning that the promise needs.

AN EXCEPTION OF A HANDLER IS RAISED AT THE `yield`
A handler runs outside the code that it handles: the `yield` suspends the code, and thus the `try` blocks
of the code are not active while the handler runs. So that these blocks see a failure of the handler:
1. `addHandler` and `DynamicCode.handle` catch the exception of the handler and keep it in HandlerExn,
   with its stack trace (`HandlerFailure.Keep`).
2. They end the handler as if it completed, and the code resumes at its `yield`.
3. `Yield` clears HandlerExn and raises the same exception object (`HandlerFailure.Raise`).
For the code, the `yield` fails. The result is the same as for a function call that fails: a `try` around
the `yield` catches the exception, `finally` and `use` run, and an exception that no `try` catches leaves
the run. If the code is itself the body of a handler, step 1 continues at the `yield` of that handler.
`UnhandledEffect` in a handler body follows this rule too: it is raised at the `yield` in the handler
body, and if the body does not catch it, then at the `yield` that the handler took.
HandlerExn is not null only from step 1 to step 3. Each resumption goes to a `yield`, thus nothing other
than `Yield` must read it.

A FAILURE THAT CROSSES d RUNS COSTS O(d)
With one run for each recursive call, a failure goes through steps 1 to 3 once for each level. A capture copies the
stack trace, so a trace that grows at each level costs O(d²): 5 s at a depth of 8192, where a capture at one level costs 24 ms. Thus a capture is
made once, at the first handler, and each level raises that capture again. The trace of each raise is the captured
trace and the frames to the next handler, and these frames are not kept. So `e.StackTrace` at the place that catches
the exception has two parts, one after the other with no line between them, for each depth:
- the frames from the first raise to the first handler;
- the frames from the last `yield` to the `catch`.
The frames of the levels between them are not in the trace. `HandlerFailure` knows a capture from the object of the
exception, thus a new exception at a level starts a new capture and a new trace. An exception object that
code raises two times can show the trace of the first time, when the first failure was the last one on the thread.

TWO WAYS TO RUN CODE: TO ITS END ON THE STACK, OR AS A FRAME
`compile` runs code to its end on the stack of the caller. A handler that calls `compile` again makes a
recursion on the CLR stack: the depth of the recursion is limited by the stack of the thread.
`start` makes code that can wait as a frame: its state machine is then a field of an object on the heap
(`MachineFrame`). An effect that no handler of the code takes does not fail: the scheduler of the code gives the
answer (`Scheduler.StartCallee`, which starts the callee). The depth of such a recursion is limited by memory:
- `start` runs the code on the stack until it ends or needs a callee. While the scheduler has stack
  (`Scheduler.HasStack`: a fixed depth, and a test of the stack of the thread), the callee starts at once, on the
  stack of that `start`, as for a plain function call: a callee that ends there costs no frame.
- With no stack for a callee, the code moves to a frame that waits for its effect. The `start` calls on the stack
  then end one after the other, and each one moves its code to a frame that waits for the frame of its callee
  (`Caller`). The loop `Scheduler.run` continues with the last frame (`Active`), from the bottom of the stack.
- So the CLR stack holds the last calls of a deep recursion, up to a fixed bound, and the heap holds the others.
  A recursion that is not deep never makes a frame.
- Code that ends with no frame gives null, and its result is in `Result` of the scheduler of the context. Read
  `Result` before the next start.
- The context of a frame is a value of the caller, for the function that starts the callees. It also gives the
  scheduler (`IFrameContext`). `start` and `defer` have this one parameter before the code, with a generic
  type, for a reason: see "DO NOT" below.
- A frame that waits has its effect in `Value`. The loop gives the result with `Resume`, or the failure with
  `Fail`: the failure is raised at the `yield`, as for a handler (see below), thus with the same cost of O(d).
- Code waits for a frame that it made (a block in a different context) with a `yield` of that frame.
- `runToEnd context code` is the entry from plain code: the start, then the loop, as one run of the scheduler
  (`Scheduler.Enter`). `Scheduler.entry` is the same for a start that is a plain function.
- `startThen context next code` is `next (start context code)`, with `next` in the state machine. Use it in an
  `inline` function that does other work after the start: see "DO NOT".
- `defer` runs nothing: the loop starts the frame.
- `startBounded` is for code that the caller chooses at run time (a stored function), where a chain of `start`
  calls could be as deep as the data: each one would run inside the code of the one before it. It is `start`
  while the scheduler has stack, and counts as one level of the depth; then it is `defer`.
- A frame that ended goes to a pool of its machine type in the scheduler (`MachineFrame`, `Release`), and the next
  start of that code uses it again. The loop is the only code that releases a frame. Do not keep a frame after it
  ended.
- The promise holds for these functions as for `compile`: FS3511 where the code is not static. The dynamic
  frame has the same results.

DO NOT
- Do not add `#nowarn "3511"` to this file, or NoWarn FS3511 to a project for an optimised build.
  That removes the warning of the promise.
- Do not put a `fun`, a `let` or a function call between `if __useResumableCode then` and
  `__stateMachine` in `compile`, and do not move `__stateMachine` into a helper function. That is case 3.
- Do not add a second function that makes the state machine object for the dynamic mode
  (EffectfulResumptionDynamicInfo). `DynamicCode.machine` is the only one, and only `compileDynamic`,
  `startDynamic`, `startBoundedDynamic`, `runToEndDynamic` and `deferDynamic` call it. A new function that runs
  code must call `compile`, `start`, `startThen`, `startBounded`, `runToEnd`, `defer` or one of these five.
- Do not remove `inline` from a function or a member that gets or returns EffectfulCode<_>. Without
  `inline`, each caller becomes dynamic (with FS3511, and FS3501 at the definition).
- Do not remove an `[<InlineIfLambda>]` or a `[<NoDynamicInvocation>]` before you read the note at its place.
- Do not give `start` or `defer` a parameter that a caller fills with an expression that is not a variable, for
  example a scheduler that the caller reads from its context (`cx.sched`), or a parameter of type `obj` (the caller
  then makes a conversion). The compiler binds such an argument with a `let` after the `let` of the code, between
  the code and `__stateMachine`. It then does not find the definition of code that is not a plain lambda (the
  result of an `inline` function with a pattern as parameter, or `k x` for a block with a parameter), and gives
  FS3511. A generic `context` gets a variable, with no conversion; the body of `AfterCode` reads what it needs.
  The shapes `startCodeWithPattern` and `scopedFrameWithParameter` of FCCTT.Test/EffectfulCode/promise/Shapes.fs are the guard.
- Do not write an `inline` function that gets code and does work with the result of `start`, such as
  `runLoop (start context code)`, in plain code. For the same reason the compiler does not find the code: the state
  machine must be the full body after the `let` of the code. Use `runToEnd`, or `startThen`: its `next` runs in the
  exit code of the state machine. In `ef { }` this limit does not apply: the state machine of the `ef { }` knows
  its code.
  The shape `runLoopHelperWithPattern` is the guard, and `runLoopAfterStartWithPattern` shows the warning.
- Do not use `#nowarn` for FS3511 at the definition of a new `inline` function that gets code as a
  parameter and calls `compile`, `start`, `startThen`, `startBounded`, `runToEnd` or `defer`. That warning is for the method body of the function (see `compile`).
  Add `[<NoDynamicInvocation>]` to the function.
- Do not put the `try` of `addHandler` around `code.Invoke`, or the `try` of `DynamicCode.handle` around
  the code: an exception of the code is not an exception of a handler. It must not go back to the `yield`.
- Do not call `ExceptionDispatchInfo.Capture` or `ExceptionDispatchInfo.Throw(exn)` at a `yield` or in a handler.
  Each level then copies the trace (see "A FAILURE THAT CROSSES d RUNS COSTS O(d)").

UNOPTIMISED BUILDS (Debug, `--optimize-`)
The compiler keeps `let` bindings that it removes in an optimised build, and cannot reduce the code.
All code is dynamic, and each run gives FS3511. The promise holds, but a Debug build has many warnings.
A project can add NoWarn FS3511 with the condition `'$(Configuration)' == 'Debug'`, and no other condition.
Only an optimised build shows which code is static. `dotnet fsi` optimises by default.

HOW TO CHECK A CHANGE (from the root of the repository; checked with .NET SDK 10.0.113)
- `dotnet test FCCTT/FCCTT.sln -c Release --filter FullyQualifiedName~EffectfulCode`, then the same with `-c Debug`.
  In Release, FS3511 is an error for the test project, and StaticRunsAreStateMachines looks for the
  state machine of each static run. EachShapeIsStaticOrWarned builds `FCCTT.Test/EffectfulCode/promise/Shapes.fs`
  and fails for a shape that is dynamic with no warning, and for a STATIC shape that is not a state machine.
  Add each new way to run code to `FCCTT.Test/EffectfulCode/promise/Shapes.fs`.
- The build of FCCTT must show no warning. *)

module EffectfulCode

#nowarn "3513" // warning FS3513: 可恢复的代码调用。如果要根据现有可恢复代码定义新的低级别可恢复代码，请取消显示此警告。
#nowarn "3514"

open System.Diagnostics
open System.Runtime.CompilerServices
open System.Runtime.ExceptionServices
open Microsoft.FSharp.Core
open Microsoft.FSharp.Core.CompilerServices
open Microsoft.FSharp.Core.CompilerServices.StateMachineHelpers

/// The steps 1 and 3 of "AN EXCEPTION OF A HANDLER IS RAISED AT THE `yield`" (see the top of the file).
// These members run only for a failure. They are public because `addHandler` and `Yield` are `inline`.
[<AbstractClass; Sealed>]
type HandlerFailure private () =
    // The last failure that `Raise` raised on this thread. The next handler gets the same exception object, and uses
    // this capture. A failure that goes up d runs thus has one capture. A field of the state machine cannot do this:
    // the handler that catches the exception is in a different run. This keeps the last exception of a thread alive.
    [<System.ThreadStatic; DefaultValue>]
    static val mutable private raised: ExceptionDispatchInfo

    /// The capture of an exception that a handler caught.
    static member Keep(e: exn) : ExceptionDispatchInfo =
        let last = HandlerFailure.raised

        if not (isNull last) && obj.ReferenceEquals(last.SourceException, e) then
            last
        else
            ExceptionDispatchInfo.Capture e

    /// Raises the exception of a capture. The stack trace is the captured trace and the frames of this raise.
    [<StackTraceHidden>]
    static member Raise(failure: ExceptionDispatchInfo) : unit =
        HandlerFailure.raised <- failure
        failure.Throw()

[<Struct>]
type EffectfulCodeState =
    { mutable Value: obj
      mutable EffectType: System.Type
      // The exception of a handler, until `Yield` raises it at the `yield` (see the top of the file).
      mutable HandlerExn: ExceptionDispatchInfo }

type NoEffect = NoEffect
exception UnhandledEffect of string

type IEffectfulCodeSM = IResumableStateMachine<EffectfulCodeState>
type EffectfulCodeSM = ResumableStateMachine<EffectfulCodeState>
type EffectfulResumptionFunc = ResumptionFunc<EffectfulCodeState>
type EffectfulResumptionDynamicInfo = ResumptionDynamicInfo<EffectfulCodeState>

type EffectfulCode<'codeT> = ResumableCode<EffectfulCodeState, 'codeT>

module DynamicCode =
    let inline combine (sm: byref<EffectfulCodeSM>, code1: EffectfulCode<_>, code2: EffectfulCode<_>) =
        if code1.Invoke(&sm) then
            code2.Invoke(&sm)
        else
            let rec resume (mf: EffectfulResumptionFunc) =
                EffectfulResumptionFunc(fun sm ->
                    if mf.Invoke(&sm) then
                        code2.Invoke(&sm)
                    else
                        sm.ResumptionDynamicInfo.ResumptionFunc <- resume sm.ResumptionDynamicInfo.ResumptionFunc
                        false)

            sm.ResumptionDynamicInfo.ResumptionFunc <- resume sm.ResumptionDynamicInfo.ResumptionFunc
            false

    let inline bind (sm: byref<EffectfulCodeSM>, code: EffectfulCode<'codeT>, cont: 'codeT -> EffectfulCode<'contT>) =
        combine (
            &sm,
            code,
            EffectfulCode<'contT>(fun sm' ->
                if sm'.Data.EffectType <> typeof<NoEffect> then
                    raise (UnhandledEffect sm'.Data.EffectType.Name)

                let resumed = Unchecked.unbox<'codeT> sm'.Data.Value
                (cont resumed).Invoke(&sm'))
        )

    // Runs a step of a handler body. This is the `try` block of the first branch of `addHandler`. In closures,
    // a body that suspends continues in a later MoveNext, thus each of its steps needs this block.
    let rec catchHandlerExn (sm: byref<EffectfulCodeSM>) (step: EffectfulResumptionFunc) =
        let __stack_fin =
            try
                step.Invoke(&sm)
            with e ->
                sm.Data.HandlerExn <- HandlerFailure.Keep e
                true

        if __stack_fin then
            true
        else
            let rf = sm.ResumptionDynamicInfo.ResumptionFunc
            sm.ResumptionDynamicInfo.ResumptionFunc <- EffectfulResumptionFunc(fun sm' -> catchHandlerExn &sm' rf)
            false

    let rec handle (sm: byref<EffectfulCodeSM>) (handler: 'e -> EffectfulCode<_>) (code: EffectfulCode<'c>) =
        let __stack_code_fin = code.Invoke(&sm)

        if __stack_code_fin then
            true
        elif sm.Data.EffectType <> typeof<'e> then
            let rf = sm.ResumptionDynamicInfo.ResumptionFunc

            sm.ResumptionDynamicInfo.ResumptionFunc <-
                EffectfulResumptionFunc(fun sm' ->
                    handle &sm' handler (EffectfulCode<'c>(fun sm'' -> rf.Invoke(&sm''))))

            false
        else
            sm.Data.EffectType <- typeof<NoEffect>
            let raised = Unchecked.unbox<'e> sm.Data.Value
            let rf = sm.ResumptionDynamicInfo.ResumptionFunc

            sm.ResumptionDynamicInfo.ResumptionFunc <-
                EffectfulResumptionFunc(fun sm ->
                    combine (
                        &sm,
                        EffectfulCode<_>(fun sm ->
                            catchHandlerExn &sm (EffectfulResumptionFunc(fun sm -> (handler raised).Invoke(&sm)))),
                        EffectfulCode<'c>(fun sm -> handle &sm handler (EffectfulCode<'c>(fun sm -> rf.Invoke(&sm))))
                    ))

            false

    /// The state machine object of the dynamic mode, before its first step.
    // PROMISE: this is the only function that makes that object (see "DO NOT" at the top of the file).
    // A run changes ResumptionFunc, so each run must start from its own info object.
    let machine (code: EffectfulCode<'codeT>) : EffectfulCodeSM =
        let resumptionInfo =
            { new EffectfulResumptionDynamicInfo(EffectfulResumptionFunc(fun sm -> code.Invoke(&sm))) with
                member info.MoveNext sm =
                    if info.ResumptionFunc.Invoke(&sm) then
                        sm.ResumptionPoint <- -1

                member info.SetStateMachine(sm, state) = () }

        let mutable sm = new EffectfulCodeSM()
        sm.ResumptionDynamicInfo <- resumptionInfo
        sm.Data.EffectType <- typeof<NoEffect>
        sm

let inline async_sm_next(x: byref<'T> when 'T :> IAsyncStateMachine) = x.MoveNext()

// PROMISE: this test does not select the mode (see the top of the file). The compiler keeps the first
// branch in a state machine, and the second branch in closures. The two branches must give the same results.
// `[<InlineIfLambda>]` lets the optimiser copy a lambda argument into this body. Then a closure such as
// `let run = compile (addHandler h code)` can be static. Without the attribute, the promise holds
// (FS3511 replaces the state machine), but the shape `localClosureNoPipe` of FCCTT.Test/EffectfulCode/promise/Shapes.fs fails.
// A `__stack_` value stays on the stack: the state machine does not keep it across a suspension.
// The `try` block is around the handler only, not around `code`. The compiler continues a handler body
// that suspended inside this block, thus the block also catches an exception after the suspension.
let inline addHandler ([<InlineIfLambda>] handler: 'e -> EffectfulCode<'resumeT>) ([<InlineIfLambda>] code: EffectfulCode<'codeT>) =
    EffectfulCode<'codeT>(fun sm -> 
        if __useResumableCode
        then
            let __stack_fin1 = code.Invoke(&sm)
            if __stack_fin1 then
                true
            elif sm.Data.EffectType <> typeof<'e> then
                // Not this handler's effect: stay suspended so that an outer handler sees it.
                false
            else
                sm.Data.EffectType <- typeof<NoEffect>
                let code_resume_point = sm.ResumptionPoint
                let raised = Unchecked.unbox<'e> sm.Data.Value
                let mutable __stack_fin2 = false
                try
                    // Keep the `let`: the compiler does not make resumable code from the right side of `<-`.
                    let __stack_handler_fin = (handler raised).Invoke(&sm)
                    __stack_fin2 <- __stack_handler_fin
                with e ->
                    // The handler failed: the code resumes, and `Yield` raises the exception.
                    sm.Data.HandlerExn <- HandlerFailure.Keep e
                    __stack_fin2 <- true
                if __stack_fin2 then
                    sm.ResumptionPoint <- code_resume_point
                    false
                else
                    false
        else
            DynamicCode.handle &sm handler code
    )

/// Compiles `code` for the dynamic mode: closures, with no state machine and no warning.
/// Use it when the code is a value that the compiler cannot see, for example a parameter.
// PROMISE: this is the only function that selects the dynamic mode with no warning. It is not `inline`
// and it does not contain `__useResumableCode`, thus the compiler never gives FS3511 for it.
// Do not make a second function of this type, and do not call this function in a wrapper that hides
// the word "Dynamic" from the user.
let compileDynamic (code: EffectfulCode<'codeT>) : unit -> 'codeT =
    fun () ->
        let mutable sm = DynamicCode.machine code

        while sm.ResumptionPoint <> -1 do
            async_sm_next &sm
        Unchecked.unbox<'codeT> sm.Data.Value

/// Compiles `code` to a function that runs it. The result is one state machine when the compiler sees
/// all the code at the place of the run: `compile code ()`, `(code |> compile) ()` or
/// `let run () = compile code ()`. If not, the compiler gives warning FS3511 and the run is dynamic.
/// A closure such as `let run = compile code` is static only when the optimiser can copy `code` into it.
// PROMISE: this is the only place that selects the mode (see the top of the file).
// - The test is the full body, and its first branch is `__stateMachine` itself. Do not put a `fun`, a
//   `let` or a call between them: the compiler then uses the second branch and gives no warning.
// - `()` is a parameter, not a `fun () ->` in the first branch, for the same reason. With `compile code`
//   and no `()`, the test is in a closure and `code` is outside it: the compiler gives FS3511, unless
//   `[<InlineIfLambda>]` copied `code` into the closure.
// - The second branch runs only after FS3511. It must call `compileDynamic`.
// - An `inline` function also has a method body, for a caller that cannot inline it (reflection, a
//   different language). That body cannot be static. `[<NoDynamicInvocation>]` makes that body raise
//   NotSupportedException: without it, such a caller gets the dynamic mode with no warning.
[<NoDynamicInvocation>]
let inline compile ([<InlineIfLambda>] code: EffectfulCode<'codeT>) () : 'codeT =
    if __useResumableCode
    then
        __stateMachine<EffectfulCodeState, 'codeT>
            (MoveNextMethodImpl<_>(fun sm -> 
                __resumeAt sm.ResumptionPoint
                let __stack_code_fin = code.Invoke(&sm)
                if __stack_code_fin then
                    sm.ResumptionPoint  <- -1))
            (SetStateMachineMethodImpl<_>(fun sm state -> ()))
            (AfterCode<_,_>(fun sm ->
                async_sm_next &sm
                while sm.ResumptionPoint <> -1 do async_sm_next &sm
                Unchecked.unbox<'codeT> sm.Data.Value))
    else
        compileDynamic code ()

// ---------------------------------------------------------------- frames

/// The indexes of the pools of frames: one for each machine type.
module FramePoolIndex =
    let mutable private last = 0

    /// A new index, larger than 0.
    let next () : int = System.Threading.Interlocked.Increment(&last)

/// The pool of the frames of one machine type, in a scheduler: see `MachineFrame`.
[<Struct; NoEquality; NoComparison>]
type FramePool =
    [<DefaultValue(false)>]
    val mutable Head: Frame

    [<DefaultValue(false)>]
    val mutable Count: int

/// Code that waits as an object on the heap. See "TWO WAYS TO RUN CODE" at the top of the file.
and [<AbstractClass; AllowNullLiteral>] Frame() =
    /// A value of the code that made the frame, for the function that starts its callees. The loop does not read it.
    [<DefaultValue>]
    val mutable Context: obj

    /// The frame that waits for this frame: it gets the result. Null for the first frame of a loop.
    [<DefaultValue>]
    val mutable Caller: Frame

    /// Only on a frame that a start gave, until the loop or the caller takes it: the frame to continue with, if
    /// that is not this frame. The code of this frame then waits for a callee that waits in a frame too, and so on:
    /// `Active` is the last one of that chain. Null: this frame.
    [<DefaultValue>]
    val mutable Active: Frame

    /// The next frame in a pool.
    [<DefaultValue>]
    val mutable NextFree: Frame

    /// Runs the code until it ends, or waits for an effect that no handler inside it took.
    abstract MoveNext: unit -> unit

    abstract IsDone: bool

    /// True when the code waits for an effect. False before the first step, after `Resume` or `Fail`, and at the end.
    abstract IsWaiting: bool

    /// The result when the code ended, the effect when it waits.
    abstract Value: obj

    /// Gives the result of the effect. The code continues at its `yield` in the next `MoveNext`.
    abstract Resume: obj -> unit

    /// Gives the failure of the effect. The next `MoveNext` raises it at the `yield`.
    abstract Fail: exn -> unit

    /// The loop calls this for a frame that ended, after it read `Value`: the frame can be used again for other
    /// code. Do not use a frame after its release.
    abstract Release: Scheduler -> unit

    default _.Release(_: Scheduler) = ()

/// The state of one loop of frames, and the function that starts the callee of an effect.
/// One thread uses a scheduler at a time.
and [<AllowNullLiteral>] Scheduler() =
    /// The result of the last code that ended. `start` puts it here when it gives no frame.
    [<DefaultValue>]
    val mutable Result: obj

    /// The number of `Scheduler.run` calls that are active now. More than 1: a loop runs inside a loop, and that
    /// part of the recursion is on the CLR stack with no bound.
    [<DefaultValue>]
    val mutable Loops: int

    /// The largest value that `Loops` had.
    [<DefaultValue>]
    val mutable MaxLoops: int

    /// The number of runs to the end that are active now (`runToEnd`, `Scheduler.entry`): a start of code from plain
    /// code, with the loop after it. More than 1: plain code ran code to its end inside other code of this
    /// scheduler, and that part of the recursion is on the CLR stack with no bound.
    [<DefaultValue>]
    val mutable Entries: int

    /// The largest value that `Entries` had.
    [<DefaultValue>]
    val mutable MaxEntries: int

    /// The number of starts that run now on the CLR stack, one in the other: a callee that `start` runs for its
    /// code, and each `startBounded`.
    [<DefaultValue>]
    val mutable Depth: int

    /// The largest value that `Depth` had, for a test.
    [<DefaultValue>]
    val mutable MaxDepth: int

    /// The number of frames that code waited in, for a test and a measurement: with no pool, each is an allocation.
    [<DefaultValue>]
    val mutable FramesMade: int64

    /// The pools of the frames that ended, by the index of their machine type.
    [<DefaultValue>]
    val mutable Pools: FramePool[]

    /// The largest value of `Depth`. Up to this depth a callee runs on the CLR stack of its caller, as a plain
    /// function call does; a recursion that is deeper waits in frames on the heap. The number is a trade-off:
    /// each level uses the CLR stack (about 1 KB in optimised code, some KB in code that is not optimised), and
    /// the garbage collector reads all of the stack at each collection.
    static member DepthLimit = 200

    /// The largest number of frames that the pool of one machine type keeps. A recursion that is deeper than this
    /// gives the other frames to the garbage collector.
    static member PoolLimit = 256

    /// True when one more start can run on the CLR stack: the depth is under the limit, and the thread has stack.
    /// The stack test makes the bound safe for each size of stack, also when one level uses much stack (code that
    /// the JIT has not optimised, the dynamic mode).
    member inline sched.HasStack: bool =
        sched.Depth < Scheduler.DepthLimit
        && RuntimeHelpers.TryEnsureSufficientExecutionStack()

    /// The start of a run to the end. A scheduler that must not run code inside its code raises an error here.
    abstract Enter: unit -> unit

    default sched.Enter() =
        sched.Entries <- sched.Entries + 1

        if sched.Entries > sched.MaxEntries then
            sched.MaxEntries <- sched.Entries

    /// The end of a run to the end: also after a failure.
    member sched.Leave() = sched.Entries <- sched.Entries - 1

    /// Starts the code that answers `effect`, an effect that no handler of some code took. `context` is the
    /// context of that code. The result is as for `start`: null with the answer in `Result`, or a frame.
    /// A failure is the failure of the effect: it is raised at the `yield`.
    /// The default knows only the effect of a block: a frame that the code made (`yield frame`).
    abstract StartCallee: effect: obj * context: obj -> Frame

    default _.StartCallee(effect: obj, _: obj) : Frame =
        match effect with
        | :? Frame as block -> block
        | null -> raise (UnhandledEffect "unit")
        | effect -> raise (UnhandledEffect(effect.GetType().Name))

    interface IFrameContext with
        member sched.Scheduler = sched

/// The context of the code of a frame: it gives the scheduler of the loop that runs the frame. `start` puts the
/// result of code that ended with no frame there. A scheduler is its own context, for code that needs no other.
and [<AllowNullLiteral>] IFrameContext =
    abstract Scheduler: Scheduler

module Scheduler =
    /// Runs `first` to its end, with each frame that it waits for, and gives its result. `first` is the result of
    /// `start`, `startBounded` or `defer` with a context of this scheduler; null means that the result is in
    /// `sched.Result` already.
    /// A frame that waits for an effect gets its answer from `sched.StartCallee`, which gets the effect and the
    /// `Context` of the frame. A failure of that function, or of a frame, goes to the frame that waits for it
    /// (`Fail`); a failure that the first frame does not catch leaves the loop.
    /// The CLR stack does not grow with the number of frames that wait: each frame has its `Caller`.
    let run (sched: Scheduler) (first: Frame) : obj =
        sched.Loops <- sched.Loops + 1

        if sched.Loops > sched.MaxLoops then
            sched.MaxLoops <- sched.Loops

        try
            if not (isNull first) then
                // `current` is the frame that runs: it must make a step (`step`), or it waits for an effect that
                // no code started yet. The other frames wait for their callee frame: `Caller` of that frame.
                let mutable current = first

                if not (isNull first.Active) then
                    current <- first.Active
                    first.Active <- null

                let mutable step = not current.IsWaiting
                let mutable failure: exn = null
                let mutable running = true

                while running do
                    if step then
                        let mutable ended = false

                        try
                            current.MoveNext()

                            if current.IsDone then
                                sched.Result <- current.Value
                                ended <- true
                            else
                                step <- false
                        with e ->
                            failure <- e

                        if ended || not (isNull failure) then
                            let caller = current.Caller

                            if ended then
                                current.Release sched

                            if isNull caller then
                                running <- false
                            else
                                current <- caller

                                if ended then
                                    current.Resume sched.Result
                                else
                                    current.Fail failure
                                    failure <- null
                    else
                        // `current` waits for an effect. A callee that ends with no frame gives its answer at once.
                        // A failure of the start is the failure of the effect.
                        step <- true

                        try
                            let next = sched.StartCallee(current.Value, current.Context)

                            if isNull next then
                                current.Resume sched.Result
                            else
                                next.Caller <- current

                                if isNull next.Active then
                                    current <- next
                                else
                                    current <- next.Active
                                    next.Active <- null

                                step <- not current.IsWaiting
                        with e ->
                            current.Fail e

                if not (isNull failure) then
                    // One capture at the end of the loop, or the capture of the last `yield`: not one for each level.
                    (HandlerFailure.Keep failure).Throw()

            sched.Result
        finally
            sched.Loops <- sched.Loops - 1

    /// A run to the end from plain code: `start ()` starts code of this scheduler, and the loop continues it. The
    /// start is in the run too: it can be most of the work.
    let entry (sched: Scheduler) (start: unit -> Frame) : obj =
        sched.Enter()

        try
            run sched (start ())
        finally
            sched.Leave()

/// The frame of a state machine: of the compiler (static), or `EffectfulCodeSM` (dynamic).
[<Sealed; AllowNullLiteral>]
type MachineFrame<'M when 'M :> IAsyncStateMachine and 'M :> IResumableStateMachine<EffectfulCodeState>>() =
    inherit Frame()

    // A `val mutable` field: `MoveNext` must change the machine in its place, not a copy.
    [<DefaultValue(false)>]
    val mutable Machine: 'M

    // The index of the pool of this machine type in `Scheduler.Pools`. 0: no frame of this type ended yet.
    [<DefaultValue>]
    static val mutable private poolIndex: int

    /// True when the code waits for an effect that no handler took. A handler that takes an effect sets NoEffect.
    // The static machine starts with null and the dynamic one with NoEffect.
    static member inline IsEffect(effectType: System.Type) =
        not (isNull effectType) && not (obj.ReferenceEquals(effectType, typeof<NoEffect>))

    /// Runs the machine until it ends or waits. A handler of the code ends each of its effects with a suspension
    /// (see `addHandler`), and the loop here continues after it.
    static member inline Step(sm: byref<'M>) =
        async_sm_next &sm

        while sm.ResumptionPoint <> -1 && not (MachineFrame<'M>.IsEffect sm.Data.EffectType) do
            async_sm_next &sm

    /// A frame with a copy of the machine: from the pool, or a new one.
    // A frame holds all the local values of its code, so the frame of a large rule is large (several hundred
    // bytes): with a new one for each use, the frames were half of the allocation of a run.
    static member private Move(sm: byref<'M>, context: IFrameContext, sched: Scheduler) : MachineFrame<'M> =
        let index = MachineFrame<'M>.poolIndex
        let pools = sched.Pools
        let mutable frame: MachineFrame<'M> = null

        if index > 0 && not (isNull pools) && index < pools.Length then
            let pool = &pools[index]
            let head = pool.Head

            if not (isNull head) then
                pool.Head <- head.NextFree
                pool.Count <- pool.Count - 1
                head.NextFree <- null
                frame <- Unsafe.As<MachineFrame<'M>> head

        if isNull frame then
            frame <- MachineFrame<'M>()

        sched.FramesMade <- sched.FramesMade + 1L
        frame.Machine <- sm
        frame.Context <- context
        frame

    // The machine is cleared: a frame in the pool must not keep the values of its last run alive.
    override frame.Release(sched: Scheduler) =
        frame.Machine <- Unchecked.defaultof<'M>
        frame.Context <- null
        frame.Caller <- null
        frame.Active <- null
        let mutable index = MachineFrame<'M>.poolIndex

        if index = 0 then
            // Two threads can give two indexes to one type: then one pool has no use, which is harmless.
            index <- FramePoolIndex.next ()
            MachineFrame<'M>.poolIndex <- index

        let mutable pools = sched.Pools

        if isNull pools || index >= pools.Length then
            let larger = Array.zeroCreate<FramePool> (max 256 (2 * (index + 1)))

            if not (isNull pools) then
                System.Array.Copy(pools, larger, pools.Length)

            pools <- larger
            sched.Pools <- larger

        let pool = &pools[index]

        if pool.Count < Scheduler.PoolLimit then
            frame.NextFree <- pool.Head
            pool.Head <- frame
            pool.Count <- pool.Count + 1

    /// The body of `start`: runs the code on the stack, and its callees too while the scheduler has stack for
    /// them (`Scheduler.HasStack`). The result is null if the code ended: its result is in `Result` of the
    /// scheduler. If not, the code waits in a frame, and the result is that frame:
    /// - with no stack for a callee, the frame waits for its effect, and the loop starts the callee;
    /// - with a callee that waits in a frame, the frame waits for that frame, and `Active` is the frame to continue.
    // Not `inline`: each `start` has only this call in its place.
    static member Start(sm: byref<'M>, context: IFrameContext) : Frame =
        let sched = context.Scheduler
        MachineFrame<'M>.Step &sm
        let mutable result: Frame = null
        let mutable running = true

        while running do
            if sm.ResumptionPoint = -1 then
                sched.Result <- sm.Data.Value
                running <- false
            elif not sched.HasStack then
                result <- MachineFrame<'M>.Move(&sm, context, sched)
                running <- false
            else
                // The callee runs here, on the stack of this start: as a plain function call, with no frame.
                let mutable callee: Frame = null
                let mutable failure: exn = null
                sched.Depth <- sched.Depth + 1

                if sched.Depth > sched.MaxDepth then
                    sched.MaxDepth <- sched.Depth

                try
                    callee <- sched.StartCallee(sm.Data.Value, context)
                with e ->
                    failure <- e

                sched.Depth <- sched.Depth - 1

                if not (isNull failure) then
                    // The steps 1 and 2 of "AN EXCEPTION OF A HANDLER IS RAISED AT THE `yield`".
                    let mutable data = sm.Data
                    data.EffectType <- typeof<NoEffect>
                    data.HandlerExn <- HandlerFailure.Keep failure
                    sm.Data <- data
                    MachineFrame<'M>.Step &sm
                elif isNull callee then
                    let mutable data = sm.Data
                    data.Value <- sched.Result
                    data.EffectType <- typeof<NoEffect>
                    sm.Data <- data
                    MachineFrame<'M>.Step &sm
                else
                    // The callee waits in a frame: this code waits for it in a frame too.
                    let frame = MachineFrame<'M>.Move(&sm, context, sched)
                    callee.Caller <- frame
                    frame.Active <- (if isNull callee.Active then callee else callee.Active)
                    callee.Active <- null
                    result <- frame
                    running <- false

        result

    /// The body of `defer`.
    static member Defer(sm: byref<'M>, context: IFrameContext) : Frame =
        MachineFrame<'M>.Move(&sm, context, context.Scheduler)

    /// The body of `runToEnd`: the start and the loop, as one run of the scheduler.
    static member RunToEnd(sm: byref<'M>, context: IFrameContext) : obj =
        let sched = context.Scheduler
        sched.Enter()

        try
            Scheduler.run sched (MachineFrame<'M>.Start(&sm, context))
        finally
            sched.Leave()

    /// The body of `startBounded`: `Start`, or `Defer` when the scheduler has no stack for one more start.
    static member StartBounded(sm: byref<'M>, context: IFrameContext) : Frame =
        let sched = context.Scheduler

        if not sched.HasStack then
            MachineFrame<'M>.Move(&sm, context, sched)
        else
            sched.Depth <- sched.Depth + 1

            if sched.Depth > sched.MaxDepth then
                sched.MaxDepth <- sched.Depth

            try
                MachineFrame<'M>.Start(&sm, context)
            finally
                sched.Depth <- sched.Depth - 1

    override frame.MoveNext() = MachineFrame<'M>.Step &frame.Machine
    override frame.IsDone = frame.Machine.ResumptionPoint = -1

    override frame.IsWaiting =
        frame.Machine.ResumptionPoint <> -1
        && MachineFrame<'M>.IsEffect frame.Machine.Data.EffectType

    override frame.Value = frame.Machine.Data.Value

    override frame.Resume(result: obj) =
        let mutable data = frame.Machine.Data
        data.Value <- result
        data.EffectType <- typeof<NoEffect>
        frame.Machine.Data <- data

    // The steps 1 and 2 of "AN EXCEPTION OF A HANDLER IS RAISED AT THE `yield`": the loop is the handler.
    override frame.Fail(failure: exn) =
        let mutable data = frame.Machine.Data
        data.EffectType <- typeof<NoEffect>
        data.HandlerExn <- HandlerFailure.Keep failure
        frame.Machine.Data <- data

/// Starts `code` in the dynamic mode, with no warning: see `start` and `compileDynamic`.
// PROMISE: as for `compileDynamic`. It is the second branch of `start`, and the opt-in for code that is a value.
let startDynamic (context: IFrameContext) (code: EffectfulCode<'codeT>) : Frame =
    let mutable sm = DynamicCode.machine code
    MachineFrame<EffectfulCodeSM>.Start(&sm, context)

/// Makes the frame of `code` in the dynamic mode, with no warning: see `defer` and `compileDynamic`.
let deferDynamic (context: IFrameContext) (code: EffectfulCode<'codeT>) : Frame =
    let mutable sm = DynamicCode.machine code
    MachineFrame<EffectfulCodeSM>.Defer(&sm, context)

/// Starts `code` in the dynamic mode with a bound on the stack, with no warning: see `startBounded`.
let startBoundedDynamic (context: IFrameContext) (code: EffectfulCode<'codeT>) : Frame =
    let mutable sm = DynamicCode.machine code
    MachineFrame<EffectfulCodeSM>.StartBounded(&sm, context)

/// Starts `code` on the stack. If it ends with no effect for the loop, there is no frame: the result is null, and
/// the result of the code is in `context.Scheduler.Result`. If it waits, its state machine moves to a new frame,
/// with `context` as its `Context`.
/// The code is static as for `compile`: the compiler must see it at this place, or it gives FS3511.
// PROMISE: the same rules as for `compile`. The test is the full body, and its first branch is `__stateMachine`.
// - The work is in `MachineFrame.Start`, so that each place of a `start` gets one call and no loop.
// - `context` is generic and it is the only parameter before the code: see "DO NOT" at the top of the file.
[<NoDynamicInvocation>]
let inline start (context: 'Context when 'Context :> IFrameContext) ([<InlineIfLambda>] code: EffectfulCode<'codeT>) : Frame =
    if __useResumableCode
    then
        __stateMachine<EffectfulCodeState, Frame>
            (MoveNextMethodImpl<_>(fun sm ->
                __resumeAt sm.ResumptionPoint
                let __stack_code_fin = code.Invoke(&sm)
                if __stack_code_fin then
                    sm.ResumptionPoint <- -1))
            (SetStateMachineMethodImpl<_>(fun sm state -> ()))
            (AfterCode<_,_>(fun sm -> MachineFrame<_>.Start(&sm, context)))
    else
        startDynamic context code

/// `next (start context code)`, as one state machine: `next` runs when the code ended or waits. For an `inline`
/// function that gets code and does work after the start, for example runs the loop.
// PROMISE: the same rules as for `compile` and `start`. `next` must be a lambda at the place of the call: it is
// the second parameter, before the code. See "DO NOT" at the top of the file for why `start` is not enough.
[<NoDynamicInvocation>]
let inline startThen
    (context: 'Context when 'Context :> IFrameContext)
    ([<InlineIfLambda>] next: Frame -> 'T)
    ([<InlineIfLambda>] code: EffectfulCode<'codeT>)
    : 'T =
    if __useResumableCode
    then
        __stateMachine<EffectfulCodeState, 'T>
            (MoveNextMethodImpl<_>(fun sm ->
                __resumeAt sm.ResumptionPoint
                let __stack_code_fin = code.Invoke(&sm)
                if __stack_code_fin then
                    sm.ResumptionPoint <- -1))
            (SetStateMachineMethodImpl<_>(fun sm state -> ()))
            (AfterCode<_,_>(fun sm -> next (MachineFrame<_>.Start(&sm, context))))
    else
        next (startDynamic context code)

/// `start` for code that the caller selects at run time, for example a stored function that makes its frame. Such
/// code can start with the start of other such code, and so on: a recursion on the CLR stack that is as deep as the
/// data. This function starts the code on the stack as `start` does, so that code which ends at once gets no
/// frame; but when `Scheduler.StartLimit` of these starts run one in the other, it gives the frame with no step
/// made, as `defer` does, and the loop makes the first step. The result is as for `start`: null, or a frame that
/// waits or that made no step.
// PROMISE: the same rules as for `compile` and `start`.
[<NoDynamicInvocation>]
let inline startBounded (context: 'Context when 'Context :> IFrameContext) ([<InlineIfLambda>] code: EffectfulCode<'codeT>) : Frame =
    if __useResumableCode
    then
        __stateMachine<EffectfulCodeState, Frame>
            (MoveNextMethodImpl<_>(fun sm ->
                __resumeAt sm.ResumptionPoint
                let __stack_code_fin = code.Invoke(&sm)
                if __stack_code_fin then
                    sm.ResumptionPoint <- -1))
            (SetStateMachineMethodImpl<_>(fun sm state -> ()))
            (AfterCode<_,_>(fun sm -> MachineFrame<_>.StartBounded(&sm, context)))
    else
        startBoundedDynamic context code

/// Runs `code` to its end in the dynamic mode, with no warning: see `runToEnd` and `compileDynamic`.
let runToEndDynamic (context: IFrameContext) (code: EffectfulCode<'codeT>) : 'codeT =
    let mutable sm = DynamicCode.machine code
    Unchecked.unbox<'codeT> (MachineFrame<EffectfulCodeSM>.RunToEnd(&sm, context))

/// Runs `code` to its end, from plain code: `start`, then the loop of the scheduler of the context. This is
/// `compile code ()` for code whose calls go to a scheduler: the depth of the recursion is not limited by the stack.
/// The run is one entry of the scheduler (`Scheduler.Enter`).
// PROMISE: the same rules as for `compile` and `start`. The loop is in the exit code of the state machine: see
// "DO NOT" at the top of the file for why an `inline` function cannot call `start` and then the loop.
[<NoDynamicInvocation>]
let inline runToEnd (context: 'Context when 'Context :> IFrameContext) ([<InlineIfLambda>] code: EffectfulCode<'codeT>) : 'codeT =
    if __useResumableCode
    then
        __stateMachine<EffectfulCodeState, 'codeT>
            (MoveNextMethodImpl<_>(fun sm ->
                __resumeAt sm.ResumptionPoint
                let __stack_code_fin = code.Invoke(&sm)
                if __stack_code_fin then
                    sm.ResumptionPoint <- -1))
            (SetStateMachineMethodImpl<_>(fun sm state -> ()))
            (AfterCode<_,_>(fun sm -> Unchecked.unbox<'codeT> (MachineFrame<_>.RunToEnd(&sm, context))))
    else
        runToEndDynamic context code

/// Makes the frame of `code` and runs nothing: the loop makes the first step. For code that the caller selects
/// at run time, for example a stored function that makes its frame: a chain of `start` calls would be a recursion.
// PROMISE: the same rules as for `compile` and `start`.
[<NoDynamicInvocation>]
let inline defer (context: 'Context when 'Context :> IFrameContext) ([<InlineIfLambda>] code: EffectfulCode<'codeT>) : Frame =
    if __useResumableCode
    then
        __stateMachine<EffectfulCodeState, Frame>
            (MoveNextMethodImpl<_>(fun sm ->
                __resumeAt sm.ResumptionPoint
                let __stack_code_fin = code.Invoke(&sm)
                if __stack_code_fin then
                    sm.ResumptionPoint <- -1))
            (SetStateMachineMethodImpl<_>(fun sm state -> ()))
            (AfterCode<_,_>(fun sm -> MachineFrame<_>.Defer(&sm, context)))
    else
        deferDynamic context code

// PROMISE: each member must be `inline`, and must make its result from its arguments only. The compiler
// reduces the code of a caller through these members. A member that is not `inline`, or that keeps code
// in a field or a collection, makes each caller dynamic (with FS3511).
type CodeBuilder() =
    // `[<InlineIfLambda>]` makes `ef { ... }` one delegate expression, which the optimiser can copy.
    member inline __.Delay([<InlineIfLambda>] g: unit -> EffectfulCode<'T>) = ResumableCode.Delay g

    member inline __.Combine(code1: EffectfulCode<unit>, code2: EffectfulCode<'codeT>) =
        ResumableCode.Combine(code1, code2)

    member inline __.Return(x: 'T) =
        EffectfulCode<'T>(fun sm ->
            sm.Data.Value <- box x
            //sm.Data.EffectType <- typeof<NoEffect>
            true)

    // The result of `code` is in Value already.
    member inline __.ReturnFrom(code: EffectfulCode<'T>) = code

    member inline self.Zero() = self.Return ()

    // PROMISE: `ResumableCode.Yield` is the only place where code suspends, on the two paths. Do not
    // replace it with a different suspension: the state machine gets its resumption points only from
    // `ResumableCode.Yield`. This member has no `__useResumableCode` test and needs none.
    member inline __.Yield(x: 'raiseT) =
        EffectfulCode<_>(fun sm ->
            sm.Data.Value <- box x
            sm.Data.EffectType <- typeof<'raiseT>

            ResumableCode
                .Combine(
                    ResumableCode.Yield(),
                    // Runs when the code resumes. If a handler failed, its exception is raised here.
                    // A handler that takes the effect resets EffectType: if it is still set, no handler
                    // took the effect and Value is not a result.
                    EffectfulCode<_>(fun sm ->
                        if not (isNull sm.Data.HandlerExn) then
                            let handlerExn = sm.Data.HandlerExn
                            sm.Data.HandlerExn <- null
                            HandlerFailure.Raise handlerExn

                        if sm.Data.EffectType <> typeof<NoEffect> then
                            let unhandled = sm.Data.EffectType.Name
                            sm.Data.EffectType <- typeof<NoEffect>
                            raise (UnhandledEffect unhandled)

                        true)
                )
                .Invoke(&sm))

    // PROMISE: this test does not select the mode (see `addHandler`). The first branch is correct only
    // in a state machine: there, a later MoveNext continues after `code`. In closures, nothing continues
    // after `code`, thus the second branch must make the continuation (DynamicCode.bind).
    member inline __.Bind(code: EffectfulCode<'codeT>, cont: 'codeT -> EffectfulCode<'contT>) =
        EffectfulCode<'contT>(fun sm -> 
            if __useResumableCode
            then
                let __stack_code_fin = code.Invoke(&sm)
                if __stack_code_fin
                then
                    let resumed = Unchecked.unbox<'codeT> sm.Data.Value
                    (cont resumed).Invoke(&sm)
                else false
            else
                DynamicCode.bind (&sm, code, cont)
        )

    // A loop that does not run its body leaves an older result in Value: Zero sets the unit result.
    member inline self.While(cond: unit -> bool, code: EffectfulCode<unit>) =
        ResumableCode.Combine(ResumableCode.While(cond, code), self.Zero())

    member inline __.TryWith(code: EffectfulCode<'T>, catch: exn -> EffectfulCode<'T>) =
        ResumableCode.TryWith(code, catch)

    // F# gives the `finally` block as a function. It does not change Value, so the result of `code` stays.
    member inline __.TryFinally(code: EffectfulCode<'T>, [<InlineIfLambda>] fin: unit -> unit) =
        ResumableCode.TryFinally(
            code,
            EffectfulCode<unit>(fun _ ->
                fin ()
                true)
        )

    member inline __.Using(resource: 'T, code: 'T -> EffectfulCode<'codeT>) = ResumableCode.Using(resource, code)

    member inline self.For(seq: seq<'T>, code: 'T -> EffectfulCode<unit>) =
        ResumableCode.Combine(ResumableCode.For(seq, code), self.Zero())

// PROMISE: `withHandler { ... }` must reduce to `compile (addHandler h2 (addHandler h1 code))`.
// - Each `[<InlineIfLambda>]` lets the optimiser apply a handler adder (a function from code to code)
//   to the code. Without them, three or more handlers do not reduce, and the result is FS3511.
// - Keep the `fun code -> ...` in the first Combine. With `>>` and no attributes, the compiler did not
//   reduce three or more handlers.
type AddHandlerBuilder() =
    member inline __.Delay([<InlineIfLambda>] g) = g ()

    member inline __.Combine
        (
            [<InlineIfLambda>] handlerAdder1: EffectfulCode<'a> -> EffectfulCode<'b>,
            [<InlineIfLambda>] handlerAdder2: EffectfulCode<'b> -> EffectfulCode<'c>
        ) =
        fun (code: EffectfulCode<'a>) -> handlerAdder2 (handlerAdder1 code)

    member inline __.Combine
        (
            [<InlineIfLambda>] code: EffectfulCode<'a>,
            [<InlineIfLambda>] handlerAdder: EffectfulCode<'a> -> EffectfulCode<'b>
        ) =
        handlerAdder code

    member inline __.Combine
        (
            [<InlineIfLambda>] handlerAdder: EffectfulCode<'a> -> EffectfulCode<'b>,
            [<InlineIfLambda>] code: EffectfulCode<'a>
        ) =
        handlerAdder code

    member inline __.Return([<InlineIfLambda>] code: EffectfulCode<_>) = code

    member inline __.Yield([<InlineIfLambda>] handler: _ -> EffectfulCode<_>) =
        fun (code: EffectfulCode<_>) -> addHandler handler code

    // `compile code` with no `()`: the result is the function that runs the code, as for `compile`.
    // `[<NoDynamicInvocation>]`: see `compile`. Without it, the method body of this member has `code`
    // as a parameter, and the build of this project gives FS3511.
    [<NoDynamicInvocation>]
    member inline __.Run([<InlineIfLambda>] code: EffectfulCode<_>) = compile code

    member inline __.Run([<InlineIfLambda>] handlerAdder: EffectfulCode<_> -> EffectfulCode<_>) = handlerAdder
