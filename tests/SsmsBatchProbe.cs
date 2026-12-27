using System;
using System.Collections.Generic;
using ManagedBatchParser;

public sealed class SsmsBatchProbe : IBatchSource, ICommandExecuter, IVariableResolver
{
    private string remaining;
    public readonly List<string> Batches = new List<string>();
    public readonly List<int> Repetitions = new List<int>();
    public bool ParserResult;

    public static SsmsBatchProbe Parse(string sql)
    {
        var probe = new SsmsBatchProbe { remaining = sql };
        using (var parser = new Parser())
        {
            parser.SetParseMode(ParseMode.RecognizeOnlyBatchDelimiter);
            parser.SetBatchDelimiter("GO");
            parser.SetBatchSource(probe);
            parser.SetCommandExecuter(probe);
            parser.SetVariableResolver(probe);
            probe.ParserResult = parser.Parse();
        }
        return probe;
    }

    public ParserAction GetMoreData(ref string text)
    {
        text = remaining ?? String.Empty;
        remaining = null;
        return ParserAction.Continue;
    }

    public ParserAction ProcessBatch(string text, int repetitions)
    {
        Batches.Add(text);
        Repetitions.Add(repetitions);
        return ParserAction.Continue;
    }

    public ParserAction Reset() { return ParserAction.Abort; }
    public ParserAction Ed(string name, ref IBatchSource source) { source = null; return ParserAction.Abort; }
    public ParserAction ExecuteShellCommand(string command) { return ParserAction.Abort; }
    public ParserAction Quit() { return ParserAction.Abort; }
    public ParserAction Exit(string statement, string mode) { return ParserAction.Abort; }
    public ParserAction IncludeFileName(string name, ref IBatchSource source) { source = null; return ParserAction.Abort; }
    public ParserAction ServerList() { return ParserAction.Abort; }
    public ParserAction List(string text) { return ParserAction.Abort; }
    public ParserAction ListVar(string name) { return ParserAction.Abort; }
    public ParserAction Error(OutputDestination destination, string name) { return ParserAction.Abort; }
    public ParserAction Out(OutputDestination destination, string name) { return ParserAction.Abort; }
    public ParserAction PerfTrace(OutputDestination destination, string name) { return ParserAction.Abort; }
    public ParserAction Connect(int timeout, string server, string user, string password) { return ParserAction.Abort; }
    public ParserAction OnError(ErrorAction action) { return ParserAction.Abort; }
    public ParserAction Xml(XmlStatus status) { return ParserAction.Abort; }
    public ParserAction Help() { return ParserAction.Abort; }
    public ParserAction ResolveVariable(string name, ref string value) { value = null; return ParserAction.Abort; }
    public ParserAction DeleteVariable(string name) { return ParserAction.Abort; }
    public ParserAction ResolveVariableOwnership(string name, string value, ref bool ownsVariable) { ownsVariable = false; return ParserAction.Abort; }
}
