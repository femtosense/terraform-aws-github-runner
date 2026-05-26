import { describe, it, expect } from 'vitest';
import { countAvailableCapacity } from './scale-up';

const FIVE_MIN_MS = 5 * 60 * 1000;
const now = Date.now();
const recentLaunch = new Date(now - 30 * 1000); // 30s ago — within boot grace
const oldLaunch = new Date(now - 10 * 60 * 1000); // 10 min ago — past boot grace

describe('countAvailableCapacity', () => {
  it('counts EC2 instance with no runnerId tag as in-flight (CreateFleet just landed)', () => {
    const ec2 = [{ instanceId: 'i-1', launchTime: recentLaunch }];
    const gh: never[] = [];
    expect(countAvailableCapacity(ec2, gh, FIVE_MIN_MS)).toBe(1);
  });

  it('counts a registered online idle runner as available', () => {
    const ec2 = [{ instanceId: 'i-1', launchTime: recentLaunch, runnerId: '42' }];
    const gh = [{ id: 42, status: 'online', busy: false }];
    expect(countAvailableCapacity(ec2, gh, FIVE_MIN_MS)).toBe(1);
  });

  it('counts an offline runner within boot grace as available (booting)', () => {
    const ec2 = [{ instanceId: 'i-1', launchTime: recentLaunch, runnerId: '42' }];
    const gh = [{ id: 42, status: 'offline', busy: false }];
    expect(countAvailableCapacity(ec2, gh, FIVE_MIN_MS)).toBe(1);
  });

  it('does NOT count an offline runner past boot grace (dead)', () => {
    const ec2 = [{ instanceId: 'i-1', launchTime: oldLaunch, runnerId: '42' }];
    const gh = [{ id: 42, status: 'offline', busy: false }];
    expect(countAvailableCapacity(ec2, gh, FIVE_MIN_MS)).toBe(0);
  });

  it('does NOT count a busy runner', () => {
    const ec2 = [{ instanceId: 'i-1', launchTime: recentLaunch, runnerId: '42' }];
    const gh = [{ id: 42, status: 'online', busy: true }];
    expect(countAvailableCapacity(ec2, gh, FIVE_MIN_MS)).toBe(0);
  });

  it('does NOT count an EC2 instance whose runner GH no longer lists (deregistered)', () => {
    const ec2 = [{ instanceId: 'i-1', launchTime: recentLaunch, runnerId: '42' }];
    const gh: never[] = [];
    expect(countAvailableCapacity(ec2, gh, FIVE_MIN_MS)).toBe(0);
  });

  it('aggregates a mixed fleet correctly', () => {
    const ec2 = [
      { instanceId: 'i-1', launchTime: recentLaunch }, // in-flight
      { instanceId: 'i-2', launchTime: recentLaunch, runnerId: '10' }, // idle
      { instanceId: 'i-3', launchTime: recentLaunch, runnerId: '11' }, // booting
      { instanceId: 'i-4', launchTime: recentLaunch, runnerId: '12' }, // busy
      { instanceId: 'i-5', launchTime: oldLaunch, runnerId: '13' }, // dead
    ];
    const gh = [
      { id: 10, status: 'online', busy: false },
      { id: 11, status: 'offline', busy: false },
      { id: 12, status: 'online', busy: true },
      { id: 13, status: 'offline', busy: false },
    ];
    // available = in-flight + idle + booting = 3
    expect(countAvailableCapacity(ec2, gh, FIVE_MIN_MS)).toBe(3);
  });

  it('handles empty inputs', () => {
    expect(countAvailableCapacity([], [], FIVE_MIN_MS)).toBe(0);
  });
});
