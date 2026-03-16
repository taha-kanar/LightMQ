const db = process.env.DRIVER === 'postgresql' ?
    require('@services/connections').pg : 
    require('@services/connections').sqlite;


async function write() {
    
}








