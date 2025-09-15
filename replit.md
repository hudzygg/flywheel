# Cult of DAO - Solana Token Voting Application

## Overview
A Solana-based DAO application where community members vote on token buyback decisions: burn tokens or airdrop them to holders. The app automatically claims creator fees and executes the winning vote on-chain.

## Architecture
- **Frontend**: Single-page HTML application with embedded CSS/JavaScript
- **Backend**: Node.js Express server handling Solana operations and voting logic
- **Database**: File-based JSON storage for votes, users, and statistics
- **Blockchain**: Solana mainnet integration via Helius RPC

## Current Configuration
- **RPC Provider**: Helius (higher rate limits than default Solana RPC)
- **Vote Duration**: 5 minutes (300 seconds)
- **Port**: 5000 (configured for Replit proxy)
- **Wallet**: HgddaWQS9Y6TsqFtKmGUk7Z2BCyBkEDHcYg4XoN2BLkY

## Environment Variables (Configured as Secrets)
- `TOKEN_MINT`: Target token address for DAO operations
- `DEV_SECRET_KEY_BASE58`: Wallet private key for transaction execution
- `RPC_URL`: Helius RPC endpoint with API key
- `RESET_KEY`: Admin key for manual operations

## Key Features
- **Community Voting**: Users vote to burn or airdrop purchased tokens
- **Automatic Execution**: Winning votes are executed on-chain automatically
- **Creator Fee Collection**: Automatically claims and uses creator fees for buybacks
- **Holder Filtering**: Only distributes airdrops to holders with ≥0.5% of supply
- **Real-time Updates**: Live voting counters and blockchain data integration

## Deployment
- **Target**: VM deployment (maintains persistent state)
- **Command**: `npm start`
- **Configured**: Ready for production deployment

## Recent Changes
- Updated from default Solana RPC to Helius for better rate limits
- Configured for Replit environment (port 5000, CORS enabled)
- Set 5-minute voting windows for better user experience
- Added all required environment variables as secure secrets

## Technical Notes
- Uses Solana web3.js and SPL Token libraries
- Implements rate limiting protection for external API calls
- File-based persistence ensures data survives restarts
- Responsive design works on mobile and desktop

Last updated: January 2025