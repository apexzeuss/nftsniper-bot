# NFT Sniper Bot

Polls Etherscan every ~12s, finds newly deployed ERC-721 / ERC-1155 contracts,
and pings your Telegram with the collection **name + symbol + contract +
deployer + an X search link** so you can find the project handle early.

## Setup

```bash
cd nft-sniper-bot
python3 -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
cp .env.example .env   # fill in keys
python bot.py
```

## Get the three keys

1. **Etherscan**: https://etherscan.io/myapikey (free).
2. **Telegram bot**: DM `@BotFather` → `/newbot` → copy the token.
3. **Chat ID**: DM your new bot any message, then visit
   `https://api.telegram.org/bot<TOKEN>/getUpdates` and copy the `chat.id`.

## How it works

- Pulls the latest block via `eth_blockNumber` (Etherscan proxy).
- For every tx in the block where `to == null` (contract creation), fetches
  the receipt to get the deployed address.
- Calls `supportsInterface(0x80ac58cd)` (ERC-721) and `0xd9b67a26` (ERC-1155).
- If it matches, reads `name()` / `symbol()` and fires a Telegram message
  with an X search URL and a guessed `@handle` link.

## Notes

- Free Etherscan tier = **5 calls/sec**. The bot does ~3 calls per
  contract-creation tx, so a busy block can burn through that quickly. If you
  get rate-limited, bump `BLOCK_LAG` or skip blocks with too many creations.
- State is persisted in `state.json` so restarts don't replay hits.
- You can swap `ETHERSCAN_URL` to a Base / Arbitrum / Polygon Etherscan
  endpoint to scan other chains. Same API shape.
- Be honest with yourself: 90% of new ERC-721s are spam / airdrop scams.
  Filter aggressively before you ape.
