using System.Security.Cryptography;
using System.Text;
using PoolGate.Core;

namespace PoolGate.Tests;

/// <summary>The account of open replies, message by message. SameAnswersTests compares it with PostgreSQL.</summary>
public sealed class ReplyLedgerTests
{
    private readonly ReplyLedger _ledger = new();

    [Fact]
    public void Two_pipelined_queries_are_settled_only_after_the_second_answer()
    {
        Send("QQ");
        Receive("TDCZ");
        Assert.False(_ledger.IsSettled);
        Receive("TDCZ");
        Assert.True(_ledger.IsSettled);
    }

    [Fact]
    public void A_batch_without_a_sync_is_not_settled_even_if_all_its_messages_are_answered()
    {
        Send("PBEH");
        Receive("12DC");
        Assert.Equal(0, _ledger.Count);
        Assert.False(_ledger.IsSettled);
        Send("S");
        Receive("Z");
        Assert.True(_ledger.IsSettled);
    }

    [Theory]
    [InlineData('T')]
    [InlineData('E')]
    public void An_open_or_failed_transaction_is_not_settled(char status)
    {
        Send("Q");
        Receive("C");
        _ledger.Receive(Backend.ReadyForQuery, [(byte)status]);
        Assert.False(_ledger.IsSettled);
    }

    [Fact]
    public void After_an_error_the_rest_of_the_batch_gets_no_answer()
    {
        Send("PBEBES" + "PS");
        Receive("1E");
        Assert.Equal(3, _ledger.Count);
        Receive("Z1Z");
        Assert.True(_ledger.IsSettled);
    }

    [Fact]
    public void After_an_error_everything_up_to_the_next_sync_is_ignored_also_when_it_is_sent_later()
    {
        Send("PB");
        Receive("E");
        Send("EQP");
        Assert.True(_ledger.NeedsSync);
        Assert.Equal(0, _ledger.Count);
        Send("S");
        Receive("Z");
        Assert.True(_ledger.IsSettled);
    }

    [Fact]
    public void Copy_data_that_comes_too_late_needs_no_server()
    {
        Send("Q");
        Receive("GEZ");
        Assert.True(_ledger.IsSettled);
        Assert.False(_ledger.Send(Frontend.CopyData));
        Assert.False(_ledger.Send(Frontend.CopyDone));
    }

    [Fact]
    public void Copy_data_may_be_sent_before_the_server_asks_for_it()
    {
        Send("QddcQ");
        Receive("GCZ");
        Assert.Equal(1, _ledger.Count);
        Receive("CZ");
        Assert.True(_ledger.IsSettled);
    }

    [Theory]
    [InlineData("PBES", "12G", "")]
    [InlineData("PBE", "12G", "S")]
    public void A_sync_in_the_middle_of_a_copy_cannot_be_counted(string before, string replies, string after)
    {
        Send(before);
        Receive(replies);
        Send(after);
        Assert.False(_ledger.IsCountable);
        Assert.False(_ledger.IsSettled);
    }

    [Theory]
    [InlineData("", "D")]
    [InlineData("", "Z")]
    [InlineData("P", "2")]
    [InlineData("PS", "Z")]
    [InlineData("Q", "1")]
    [InlineData("Q", "W")]
    public void A_reply_that_nobody_asked_for_is_never_passed_on(string sent, string replies)
    {
        Send(sent);
        Assert.Throws<ProtocolException>(() => Receive(replies));
    }

    [Fact]
    public void The_password_proof_matches_the_example_in_RFC_7677()
    {
        var verifier = ScramVerifier.Create("pencil", Convert.FromBase64String("W22ZaJ0SNY7soEsUEjb6gQ=="), 4096);
        const string Nonce = "rOprNGfwEbeRWgbNEkqO%hvYDpWUa2RaTCAfuxFIlj)hNlF$k0";
        const string Signed = $"n=user,r=rOprNGfwEbeRWgbNEkqO,r={Nonce},s=W22ZaJ0SNY7soEsUEjb6gQ==,i=4096,c=biws,r={Nonce}";
        Assert.Equal("6rriTRBi23WpRR/wtup+mMhUZUn/dB5nLTJRsjl95G4=",
            Convert.ToBase64String(HMACSHA256.HashData(verifier.ServerKey, Encoding.UTF8.GetBytes(Signed))));
        Assert.Equal(verifier.StoredKey, ScramVerifier.FromSecret(verifier.ToString()).StoredKey);
    }

    [Theory]
    [InlineData("")]
    [InlineData("SCRAM-SHA-256$4096:$:")]
    [InlineData("SCRAM-SHA-256$0:AAAA$AAAA:AAAA")]
    [InlineData("pässword")]
    public void Unusable_passwords_are_refused_at_the_start(string secret) =>
        Assert.Throws<ArgumentException>(() => ScramVerifier.FromSecret(secret));

    private void Send(string types)
    {
        foreach (var type in types)
        {
            _ledger.Send((byte)type);
        }
    }

    private void Receive(string types)
    {
        foreach (var type in types)
        {
            _ledger.Receive((byte)type, type == 'Z' ? "I"u8 : []);
        }
    }
}
