// The ipfs-cluster-ctl application.
/*package main

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/klauspost/reedsolomon"
	"io"
	"log"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/ipfs-cluster/ipfs-cluster/api"
	"github.com/ipfs-cluster/ipfs-cluster/api/rest/client"

	logging "github.com/ipfs/go-log/v2"
	peer "github.com/libp2p/go-libp2p/core/peer"
	ma "github.com/multiformats/go-multiaddr"

	uuid "github.com/google/uuid"
	cli "github.com/urfave/cli"
)

const programName = `ipfs-cluster-ctl`

// Version is the cluster-ctl tool version. It should match
// the IPFS cluster's version
const Version = "1.1.2"

var (
	defaultHost          = "/ip4/127.0.0.1/tcp/9094"
	defaultTimeout       = 0
	defaultWaitCheckFreq = time.Second
	defaultAddParams     = api.DefaultAddParams()
)

var logger = logging.Logger("cluster-ctl")

var globalClient client.Client

// Description provides a short summary of the functionality of this tool
var Description = fmt.Sprintf(`
%s is a tool to manage IPFS Cluster nodes.

Use "%s help" to list all available commands and
"%s help <command>" to get usage information for a
specific one.

%s uses the IPFS Cluster API to perform requests and
display responses in a user-readable format. The location of the IPFS
Cluster server is assumed to be %s, but can be configured
with the --host option. If several multiaddresses are specified
(comma-separated), requests will be sent to the first one and fail-over
over to the others. This also works for dns-based addresses which resolve
to multiple values.

To use the secure libp2p-http API endpoint, use "--host" with
the full cluster libp2p listener address, including the "/p2p/<peerID>"
part, or a /dnsaddr that resolves to it. Provide the cluster secret with
--secret as needed.

For feedback, bug reports or any additional information, visit
https://github.com/ipfs-cluster/ipfs-cluster.
`,
	programName,
	programName,
	programName,
	programName,
	defaultHost)

var (
	waitFlagDesc        = "Wait for the pin to reach the minimum replication factor before returning"
	waitLimitFlagDesc   = "How many peers should reach the desired status to finish waiting"
	waitTimeoutFlagDesc = "How long to --wait (in seconds). Default: forever"
)

// type peerAddBody struct {
// 	Addr string `json:"peer_multiaddress"`
// }

func out(m string, a ...interface{}) {
	fmt.Fprintf(os.Stderr, m, a...)
}

// checkErr is a helper function to check for errors and exit. formatResponse() does its own error handling for api.Error responses.
func checkErr(doing string, err error) {
	if err != nil {
		out("error %s: %s\n", doing, err)
		switch {
		case errors.Is(err, context.DeadlineExceeded):
			os.Exit(62) // ETIME
		case errors.Is(err, context.Canceled):
			os.Exit(125) // ECANCELED
		default:
			os.Exit(1)
		}
	}
}

func main() {
	ctx := context.Background()

	app := cli.NewApp()
	app.Name = programName
	app.Usage = "CLI for IPFS Cluster"
	app.Description = Description
	app.Version = Version
	app.Flags = []cli.Flag{
		cli.StringFlag{
			Name:  "host, l",
			Value: defaultHost,
			Usage: `API endpoint multiaddresses (comma-separated)`,
		},
		cli.StringFlag{
			Name:  "secret",
			Value: "",
			Usage: "cluster secret (32 byte pnet-key) as needed. Only when using the LibP2P endpoint",
		},
		cli.BoolFlag{
			Name:  "https, s",
			Usage: "use https to connect to the API",
		},
		cli.BoolFlag{
			Name:  "no-check-certificate",
			Usage: "do not verify server TLS certificate. only valid with --https flag",
		},
		cli.StringFlag{
			Name:  "encoding, enc",
			Value: "text",
			Usage: "output format encoding [text, json]",
		},
		cli.IntFlag{
			Name:  "timeout, t",
			Value: defaultTimeout,
			Usage: "number of seconds to wait before timing out a request",
		},
		cli.BoolFlag{
			Name:  "debug, d",
			Usage: "set debug log level",
		},
		cli.StringFlag{
			Name: "basic-auth",
			Usage: `<username>[:<password>] specify BasicAuth credentials for server that
requires authorization. implies --https, which you can disable with --force-http`,
			EnvVar: "CLUSTER_CREDENTIALS",
		},
		cli.BoolFlag{
			Name:  "force-http, f",
			Usage: "force HTTP. only valid when using BasicAuth",
		},
	}

	app.Before = func(c *cli.Context) error {
		cfg := &client.Config{}

		if c.Bool("debug") {
			logging.SetLogLevel("cluster-ctl", "debug")
			logging.SetLogLevel("apitypes", "debug")
			cfg.LogLevel = "debug"
			logger.Debug("debug level enabled")
		}

		if hexSecret := c.String("secret"); hexSecret != "" {
			secret, err := hex.DecodeString(hexSecret)
			checkErr("parsing secret", err)
			cfg.ProtectorKey = secret
		}

		cfg.Timeout = time.Duration(c.Int("timeout")) * time.Second

		cfg.SSL = c.Bool("https")
		cfg.NoVerifyCert = c.Bool("no-check-certificate")
		user, pass := parseCredentials(c.String("basic-auth"))
		cfg.Username = user
		cfg.Password = pass
		if user != "" && !cfg.SSL && !c.Bool("force-http") {
			logger.Warn("SSL automatically enabled with basic auth credentials. Set \"force-http\" to disable")
			cfg.SSL = true
		}

		enc := c.String("encoding")
		if enc != "text" && enc != "json" {
			checkErr("", errors.New("unsupported encoding"))
		}

		var configs []*client.Config
		var err error
		for _, addr := range strings.Split(c.String("host"), ",") {
			multiaddr, err := ma.NewMultiaddr(addr)
			checkErr("parsing host multiaddress", err)

			if client.IsPeerAddress(multiaddr) && c.Bool("https") {
				logger.Warn("Using libp2p-http for %s. The https flag will be ignored for this connection", addr)
			}

			var cfgs []*client.Config

			// We can auto round-robin on DNS records when using
			// libp2p-http or not using SSL. When using SSL we
			// cannot use the resolve-IPs directly.
			if client.IsPeerAddress(multiaddr) || !cfg.SSL {
				cfgs, err = cfg.AsTemplateForResolvedAddress(ctx, multiaddr)
			} else {
				cfgs = cfg.AsTemplateFor([]ma.Multiaddr{multiaddr})
			}
			checkErr("creating configs", err)
			configs = append(configs, cfgs...)
		}

		retries := len(configs)
		globalClient, err = client.NewLBClient(&client.Failover{}, configs, retries)
		checkErr("creating API client", err)

		// TODO: need to figure out best way to configure tracing for ctl
		// leaving the following as it is still useful for local debugging.
		// tracingCfg := &observations.Config{}
		// tracingCfg.Default()
		// tracingCfg.EnableTracing = true
		// tracingCfg.TracingServiceName = "cluster-ctl"
		// tracingCfg.TracingSamplingProb = 1
		// tracer = observations.SetupTracing(tracingCfg)
		return nil
	}
	app.After = func(c *cli.Context) error {
		// TODO: need to figure out best way to configure tracing for ctl
		// leaving the following as it is still useful for local debugging.
		// tracer.Flush()
		return nil
	}

	app.Commands = []cli.Command{
		{
			Name:  "id",
			Usage: "Retrieve peer information",
			Description: `
This command displays information about the peer that the tool is contacting
(usually running in localhost).
`,
			Flags: []cli.Flag{},
			Action: func(c *cli.Context) error {
				resp, cerr := globalClient.ID(ctx)
				formatResponse(c, resp, cerr)
				return nil
			},
		},
		{
			Name:        "peers",
			Usage:       "List and manage IPFS Cluster peers",
			Description: "List and manage IPFS Cluster peers",
			Subcommands: []cli.Command{
				{
					Name:  "ls",
					Usage: "list the nodes participating in the IPFS Cluster",
					Description: `
This command provides a list of the ID information of all the peers in the Cluster.
`,
					Flags:     []cli.Flag{},
					ArgsUsage: " ",
					Action: func(c *cli.Context) error {
						out := make(chan api.ID, 1024)
						errCh := make(chan error, 1)
						go func() {
							defer close(errCh)
							errCh <- globalClient.Peers(ctx, out)
						}()
						formatResponse(c, out, nil)
						err := <-errCh
						formatResponse(c, nil, err)
						return nil
					},
				},
				{
					Name:  "rm",
					Usage: "remove a peer from the Cluster",
					Description: `
This command removes a peer from the cluster. If the peer is online, it will
automatically shut down. All other cluster peers should be online for the
operation to succeed, otherwise some nodes may be left with an outdated list of
cluster peers.
`,
					ArgsUsage: "<peer ID>",
					Flags:     []cli.Flag{},
					Action: func(c *cli.Context) error {
						pid := c.Args().First()
						p, err := peer.Decode(pid)
						checkErr("parsing peer ID", err)
						cerr := globalClient.PeerRm(ctx, p)
						formatResponse(c, nil, cerr)
						return nil
					},
				},
			},
		},
		{
			Name:      "add",
			Usage:     "Add a file or directory to ipfs and pin it in the cluster",
			ArgsUsage: "<path>",
			Description: `
Add allows to add and replicate content to several ipfs daemons, performing
a Cluster Pin operation on success. It takes elements from local paths as
well as from web URLs (accessed with a GET request). Providing several
arguments will automatically set --wrap-in-directory.

Cluster "add" works, by default, just like "ipfs add" and has similar options
in terms of DAG layout, chunker, hash function etc. It also supports adding
CAR files directly (--format car), as long as they have a single root. When
adding CAR files, all the options related to dag-building are ignored.

Added content will be allocated and sent block by block to the peers that
should pin it (among which may not necessarily be the local ipfs daemon).
Once all the blocks have arrived, they will be "cluster-pinned". This makes
cluster add slower than a local ipfs add, but the result is a fully replicated
on completion. If you prefer faster adding, use the --local flag to add
directly to the local IPFS node and pin in the destinations after that.
Note that the local IPFS node may not be among the destinations, which will
leave the unpinned content in it.

Optional replication-min and replication-max factors can be provided: -1 means
"pin everywhere" and 0 means use cluster's default setting (i.e., replication
factor set in config). Positive values indicate how many peers should pin this
content.
`,
			/*
				Cluster Add supports handling huge files and sharding the resulting DAG among
				several ipfs daemons (--shard). In this case, a single ipfs daemon will not
				contain the full dag, but only parts of it (shards). Desired shard size can
				be provided with the --shard-size flag.

				We recommend setting a --name for sharded pins. Otherwise, it will be
				automatically generated.
*/
/*			Flags: []cli.Flag{
				cli.BoolFlag{
					Name:  "recursive, r",
					Usage: "Add directory paths recursively",
				},
				cli.BoolFlag{
					Name:  "quiet, q",
					Usage: "Write only hashes to output (one per line)",
				},
				cli.BoolFlag{
					Name:  "quieter, Q",
					Usage: "Write only final hash to output",
				},
				cli.BoolFlag{
					Name:  "no-stream",
					Usage: "Buffer output locally. Produces a valid JSON array with --enc=json.",
				},
				cli.BoolFlag{
					Name:  "local",
					Usage: "Add to local peer but pin normally",
				},
				cli.StringFlag{
					Name:  "name, n",
					Value: defaultAddParams.Name,
					Usage: "Sets a name for this pin",
				},
				cli.IntFlag{
					Name:  "replication-min, rmin",
					Value: defaultAddParams.ReplicationFactorMin,
					Usage: "Sets the minimum replication factor for pinning this file",
				},
				cli.IntFlag{
					Name:  "replication-max, rmax",
					Value: defaultAddParams.ReplicationFactorMax,
					Usage: "Sets the maximum replication factor for pinning this file",
				},
				cli.StringFlag{
					Name:  "expire-in",
					Usage: "Duration after which the pin should be unpinned automatically",
				},
				cli.StringSliceFlag{
					Name:  "metadata",
					Usage: "Pin metadata: key=value. Can be added multiple times",
				},
				cli.StringFlag{
					Name:  "allocations, allocs",
					Usage: "Optional comma-separated list of peer IDs",
				},
				cli.BoolFlag{
					Name:  "no-pin",
					Usage: "Do not pin after adding",
				},
				cli.BoolFlag{
					Name:  "wait",
					Usage: waitFlagDesc,
				},
				cli.DurationFlag{
					Name:  "wait-timeout, wt",
					Value: 0,
					Usage: waitTimeoutFlagDesc,
				},

				cli.BoolFlag{
					Name:  "wrap-with-directory, w",
					Usage: "Wrap a with a directory object",
				},

				cli.StringFlag{
					Name:  "format",
					Value: defaultAddParams.Format,
					Usage: "'unixfs' (add as unixfs DAG), 'car' (import CAR file)",
				},

				cli.StringFlag{
					Name:  "layout",
					Value: defaultAddParams.Layout,
					Usage: "Dag layout to use for dag generation: balanced or trickle",
				},
				cli.BoolFlag{
					Name:  "hidden, H",
					Usage: "Include files that are hidden.  Only takes effect on recursive add",
				},
				cli.StringFlag{
					Name:  "chunker, s",
					Usage: "'size-<size>' or 'rabin-<min>-<avg>-<max>'",
					Value: defaultAddParams.Chunker,
				},
				cli.BoolFlag{
					Name:  "raw-leaves",
					Usage: "Use raw blocks for leaves (experimental)",
				},
				cli.IntFlag{
					Name:  "cid-version",
					Usage: "CID version. Non default implies raw-leaves",
					Value: defaultAddParams.CidVersion,
				},
				cli.StringFlag{
					Name:  "hash",
					Usage: "Hash function to use. Implies cid-version=1",
					Value: defaultAddParams.HashFun,
				},
				cli.BoolFlag{
					Name:  "nocopy",
					Usage: "Add the URL using filestore. Implies raw-leaves. (experimental)",
				},

				// TODO: Uncomment when sharding is supported.
				cli.BoolFlag{
					Name:  "shard",
					Usage: "Break the file into pieces (shards) and distributed among peers",
				},
				cli.Uint64Flag{
					Name:  "shard-size",
					Value: defaultAddParams.ShardSize,
					Usage: "Sets the maximum replication factor for pinning this file",
				},
				// TODO: Figure progress over total bar.
				cli.BoolFlag{
					Name:  "progress, p",
					Usage: "Stream progress data",
				},
				cli.BoolFlag{
					Name:  "c_ec",
					Usage: "Use contigeous layout erasure coding",
				},
				cli.BoolFlag{
					Name:  "s_ec",
					Usage: "Use striped layout erasure coding",
				},
				cli.BoolFlag{
					Name:  "seq",
					Usage: "use this flag to add data sequentially",
				},
				cli.IntFlag{
					Name:  "or",
					Usage: "used to set the original chunks number when using erasure coding",
					Value: defaultAddParams.O,
				},
				cli.IntFlag{
					Name:  "par",
					Usage: "used to set the parity chunks number when using erasure coding",
					Value: defaultAddParams.P,
				},
			},
			Action: func(c *cli.Context) error {
				shard := c.Bool("shard")
				c_ec := c.Bool("c_ec")
				s_ec := c.Bool("s_ec")
				seq := c.Bool("seq")
				original := c.Int("or")
				parity := c.Int("par")
				//if c_ec && s_ec {
				//checkErr("", errors.New("impossible to launch multiple layouts together"))
				//}
				//if s_ec && seq {
				//checkErr("", errors.New("impossible to launch striped data layout with sequential adds"))
				//}
				name := c.String("name")
				if shard && name == "" {
					randName, err := uuid.NewRandom()
					if err != nil {
						return err
					}
					// take only first letters
					name = "sharded-" + strings.Split(randName.String(), "-")[0]
				}

				// Read arguments (paths)
				paths := make([]string, c.NArg())
				for i, path := range c.Args() {
					paths[i] = path
				}

				if len(paths) == 0 {
					checkErr("", errors.New("need at least one path"))
				}

				// Setup AddParams
				p := api.DefaultAddParams()
				p.ReplicationFactorMin = c.Int("replication-min")
				p.ReplicationFactorMax = c.Int("replication-max")
				p.O = original
				p.P = parity
				if seq {
					p.Seq = seq
				}
				if original == 0 || parity == 0 {
					checkErr("", errors.New("Make sure of a valid parameters for erasure coding "))
				}
				if expireIn := c.String("expire-in"); expireIn != "" {
					d, err := time.ParseDuration(expireIn)
					checkErr("parsing expire-in", err)
					p.ExpireAt = time.Now().Add(d)
				}

				p.Metadata = parseMetadata(c.StringSlice("metadata"))
				p.Name = name
				if c.String("allocations") != "" {
					p.UserAllocations = api.StringsToPeers(strings.Split(c.String("allocations"), ","))
				}
				p.NoPin = c.Bool("no-pin")
				p.Format = c.String("format")
				p.Shard = shard || c_ec || s_ec
				p.Cec = c_ec
				p.Sec = s_ec
				p.ShardSize = c.Uint64("shard-size")
				//p.Shard = shard
				//p.ShardSize = c.Uint64("shard-size")
				p.Recursive = c.Bool("recursive")
				p.Local = c.Bool("local")
				p.Layout = c.String("layout")
				p.Chunker = c.String("chunker")
				sizeStr := strings.Split(c.String("chunker"), "-")[1]
				Csize, _ := strconv.Atoi(sizeStr)
				p.Csize = Csize
				p.RawLeaves = c.Bool("raw-leaves")
				p.Hidden = c.Bool("hidden")
				p.Wrap = c.Bool("wrap-with-directory") || len(paths) > 1
				p.CidVersion = c.Int("cid-version")
				p.HashFun = c.String("hash")
				if p.HashFun != defaultAddParams.HashFun {
					p.CidVersion = 1
				}
				if p.CidVersion > 0 {
					p.RawLeaves = true
				}
				p.NoCopy = c.Bool("nocopy")
				if p.NoCopy {
					p.RawLeaves = true
				}

				// Prevent footgun
				if p.Wrap && p.Format == "car" {
					checkErr("", errors.New("only a single CAR file can be added and wrap-with-directory is not supported"))
				}

				out := make(chan api.AddedOutput, 1)
				var wg sync.WaitGroup
				wg.Add(1)
				go func() {
					defer wg.Done()

					var buffered []addedOutputQuiet
					var lastBuf addedOutputQuiet
					var qq = c.Bool("quieter")
					var q = c.Bool("quiet") || qq
					var bufferResults = c.Bool("no-stream")
					for v := range out {
						added := addedOutputQuiet{
							AddedOutput: v,
							quiet:       q,
						}
						lastBuf = added
						if bufferResults {
							buffered = append(buffered, added)
							continue
						}
						if !qq { // print things
							formatResponse(c, added, nil)
						}
					}
					if !lastBuf.AddedOutput.Cid.Defined() {
						return // no elements at all
					}
					if bufferResults { // we buffered.
						if qq { // [last elem]
							formatResponse(c, []addedOutputQuiet{lastBuf}, nil)
						} else { // [all elems]
							formatResponse(c, buffered, nil)
						}
					} else if qq { // we already printed unless Quieter
						formatResponse(c, lastBuf, nil)
					}
					if c.Bool("wait") {
						// In order to wait we need to get the allocation's replication factor.
						// If it errors, we use whatever we set on the request. If we set 0 or -1, then
						// no limit applies so we will wait for all.
						rplMin := p.ReplicationFactorMin
						alloc, err := globalClient.Allocation(ctx, lastBuf.AddedOutput.Cid)
						if err == nil {
							rplMin = alloc.ReplicationFactorMin
						}

						_, werr := waitFor(lastBuf.AddedOutput.Cid, api.TrackerStatusPinned, c.Duration("wait-timeout"), rplMin)
						checkErr("waiting for pin status", werr)
					}
				}()

				cerr := globalClient.Add(ctx, paths, p, out)
				wg.Wait()
				formatResponse(c, nil, cerr)
				return cerr
			},
		},
		//////////////////////////////////////////////READDDD/////////////////////////////////////////////////////
		{
			Name:      "get",
			Usage:     "Get a file or directory from ipfs",
			ArgsUsage: "hash",
			Description: `
Read a file from the system.
`,
			/*
				Cluster Add supports handling huge files and sharding the resulting DAG among
				several ipfs daemons (--shard). In this case, a single ipfs daemon will not
				contain the full dag, but only parts of it (shards). Desired shard size can
				be provided with the --shard-size flag.

				We recommend setting a --name for sharded pins. Otherwise, it will be
				automatically generated.
*/
/*			Flags: []cli.Flag{
				&cli.StringFlag{
					Name:  "mechanism",
					Usage: "Select retrieval mechanism: ECWI, allN, originalN, Rep",
					Value: "Rep", // default value
				},
			},
			Action: func(c *cli.Context) error {
				hash := c.Args().Get(0)
				if hash == "" {
					return fmt.Errorf("hash argument is required")
				}
				cid, err := api.DecodeCid(hash)
				if err != nil {
					return fmt.Errorf("invalid CID: %s", err)
				}

				mechanism := c.String("mechanism")
				if mechanism != "originalN" && mechanism != "allN" && mechanism != "Rep" && mechanism != "ECWID" {
					return fmt.Errorf("invalid mechanism '%s': must be one of originalN, allN, Rep, ECWID", mechanism)
				}
				pinInfo, err := globalClient.Status(ctx, cid, false)
				if err != nil {
					return fmt.Errorf("error getting status for CID: %s", err)
				}

				if len(pinInfo.PeerMap) == 0 {
					fmt.Printf("CID %s is NOT found in the cluster state.\n", cid.String())
					return nil
				}

				fmt.Printf("CID %s IS present in the cluster state on %d peer(s):\n", cid.String(), len(pinInfo.PeerMap))
				for peerID, info := range pinInfo.PeerMap {
					fmt.Printf("- Peer %s: status=%s\n", peerID, info.Status.String())
				}
				//HTTP Request of IPFS ls of the hash
				pin, err := globalClient.Allocation(ctx, cid)
				rootCid := pin.Reference.Cid.String()

				ipfs := globalClient.IPFS(ctx)

				// Fetch DAG node from IPFS
				stat, err := ipfs.FilesStat(ctx, "/ipfs/"+rootCid)
				if err != nil {
					log.Fatalf("FilesStat failed: %v", err)
				}

				fmt.Printf("File CID: %s\n", stat.Hash)
				fmt.Printf("File size: %d bytes\n", stat.Size)
				fmt.Printf("Cumulative size (including all blocks): %d bytes\n", stat.CumulativeSize)
				fmt.Printf("Number of blocks: %d\n", stat.Blocks)
				filesize := stat.Size

				if err != nil {
					return fmt.Errorf("could not get allocation: %w", err)
				}
				pinsOfFile := make([]api.Pin, 0)
				// get the name of the file in the cluster dag pin.Name and filter it to get the first name
				firstName := strings.Split(pin.Name, "-clusterDAG")[0]
				fmt.Printf("The first name of the file is %s:\n", firstName)
				shards := make(chan api.Pin)
				go func() {
					err := globalClient.Allocations(ctx, api.ShardType, shards)
					if err != nil {
						fmt.Printf("error getting allocations: %v\n", err)
					}
				}()
				for shard := range shards {
					//if the name of the shard shard.Name do contain the first name of the pin filtered earlier then take it into consideration
					if strings.Contains(shard.Name, firstName) {
						//save this pin in memory
						pinsOfFile = append(pinsOfFile, shard)
					}
				}
				outDir := "."

				// Ensure the directory exists
				os.MkdirAll(outDir, 0755)

				// Construct full file path
				outFile := filepath.Join(outDir, hash)

				// Create the file
				f, errr := os.Create(outFile)
				if errr != nil {
					log.Fatalf("failed to create file: %v", err)
				}
				defer f.Close()

				//RetrieveOriginal(ctx, pinsOfFile, *f, filesize)
				internal, download, recontruction := RetrieveRW(ctx, pinsOfFile, *f, filesize)
				fmt.Printf("New log reconstruction and verification time is : %s\n", recontruction.String())
				fmt.Printf("Time taken to get the internal nodes on the level before the last one: %s\n", internal.String())
				fmt.Printf("New log download time is : %s\n", download.String())
				return nil
			},
		},
		{
			Name:        "pin",
			Usage:       "Pin and unpin and list items in IPFS Cluster",
			Description: "Pin and unpin and list items in IPFS Cluster",
			Subcommands: []cli.Command{
				{
					Name:  "add",
					Usage: "Pin an item in the cluster",
					Description: `
This command tells IPFS Cluster to start managing a CID. Depending on
the pinning strategy, this will trigger IPFS pin requests. The CID will
become part of the Cluster's state and will tracked from this point.

When the request has succeeded, the command returns the status of the CID
in the cluster and should be part of the list offered by "pin ls".

An optional replication factor can be provided: -1 means "pin everywhere"
and 0 means use cluster's default setting (i.e., replication factor set in
config). Positive values indicate how many peers should pin this content.

An optional allocations argument can be provided, allocations should be a
comma-separated list of peer IDs on which we want to pin. Peers in allocations
are prioritized over automatically-determined ones, but replication factors
would still be respected.
`,
					ArgsUsage: "<CID|Path>",
					Flags: []cli.Flag{
						cli.IntFlag{
							Name:  "replication, r",
							Value: 0,
							Usage: "Sets a custom replication factor (overrides -rmax and -rmin)",
						},
						cli.IntFlag{
							Name:  "replication-min, rmin",
							Value: 0,
							Usage: "Sets the minimum replication factor for this pin",
						},
						cli.IntFlag{
							Name:  "replication-max, rmax",
							Value: 0,
							Usage: "Sets the maximum replication factor for this pin",
						},
						cli.StringFlag{
							Name:  "allocations, allocs",
							Usage: "Optional comma-separated list of peer IDs",
						},
						cli.StringFlag{
							Name:  "name, n",
							Value: "",
							Usage: "Sets a name for this pin",
						},
						cli.StringFlag{
							Name:  "mode",
							Value: "recursive",
							Usage: "Select a way to pin: recursive or direct",
						},
						cli.StringFlag{
							Name:  "expire-in",
							Usage: "Duration after which pin should be unpinned automatically",
						},
						cli.StringSliceFlag{
							Name:  "metadata",
							Usage: "Pin metadata: key=value. Can be added multiple times",
						},
						cli.BoolFlag{
							Name:  "no-status, ns",
							Usage: "Prevents fetching pin status after pinning (faster, quieter)",
						},
						cli.BoolFlag{
							Name:  "wait, w",
							Usage: waitFlagDesc,
						},
						cli.IntFlag{
							Name:  "wait-limit, wl",
							Usage: waitLimitFlagDesc,
						},
						cli.DurationFlag{
							Name:  "wait-timeout, wt",
							Value: 0,
							Usage: waitTimeoutFlagDesc,
						},
					},
					Action: func(c *cli.Context) error {
						arg := c.Args().First()
						rpl := c.Int("replication")
						rplMin := c.Int("replication-min")
						rplMax := c.Int("replication-max")
						if rpl != 0 {
							rplMin = rpl
							rplMax = rpl
						}

						var userAllocs []peer.ID
						if c.String("allocations") != "" {
							allocs := strings.Split(c.String("allocations"), ",")
							for i := range allocs {
								allocs[i] = strings.TrimSpace(allocs[i])
							}
							userAllocs = api.StringsToPeers(allocs)
							if len(userAllocs) != len(allocs) {
								checkErr("decoding allocations", errors.New("some peer IDs could not be decoded"))
							}
						}
						var expireAt time.Time
						if expireIn := c.String("expire-in"); expireIn != "" {
							d, err := time.ParseDuration(expireIn)
							checkErr("parsing expire-in", err)
							expireAt = time.Now().Add(d)
						}

						opts := api.PinOptions{
							ReplicationFactorMin: rplMin,
							ReplicationFactorMax: rplMax,
							Name:                 c.String("name"),
							Mode:                 api.PinModeFromString(c.String("mode")),
							UserAllocations:      userAllocs,
							ExpireAt:             expireAt,
							Metadata:             parseMetadata(c.StringSlice("metadata")),
						}

						pin, cerr := globalClient.PinPath(ctx, arg, opts)
						if cerr != nil {
							formatResponse(c, nil, cerr)
							return nil
						}
						handlePinResponseFormatFlags(
							ctx,
							c,
							pin,
							api.TrackerStatusPinned,
						)
						return nil
					},
				},
				{
					Name:  "rm",
					Usage: "Unpin an item from the cluster",
					Description: `
This command tells IPFS Cluster to no longer manage a CID. This will
trigger unpinning operations in all the IPFS nodes holding the content.

When the request has succeeded, the command returns the status of the CID
in the cluster. The CID should disappear from the list offered by "pin ls",
although unpinning operations in the cluster may take longer or fail.
`,
					ArgsUsage: "<CID|Path>",
					Flags: []cli.Flag{
						cli.BoolFlag{
							Name:  "no-status, ns",
							Usage: "Prevents fetching pin status after unpinning (faster, quieter)",
						},
						cli.BoolFlag{
							Name:  "wait, w",
							Usage: waitFlagDesc,
						},
						cli.IntFlag{
							Name:  "wait-limit, wl",
							Usage: waitLimitFlagDesc,
						},
						cli.DurationFlag{
							Name:  "wait-timeout, wt",
							Value: 0,
							Usage: waitTimeoutFlagDesc,
						},
					},
					Action: func(c *cli.Context) error {
						arg := c.Args().First()
						pin, cerr := globalClient.UnpinPath(ctx, arg)
						if cerr != nil {
							formatResponse(c, nil, cerr)
							return nil
						}
						handlePinResponseFormatFlags(
							ctx,
							c,
							pin,
							api.TrackerStatusUnpinned,
						)
						return nil
					},
				},
				{
					Name:  "update",
					Usage: "Pin a new item based on an existing one",
					Description: `
This command will add a new pin to the cluster taking all the options from an
existing one, including name. This means that the new pin will bypass the
allocation process and will be allocated to the same peers as the existing
one.

The cluster peers will try to Pin the new item on IPFS using the "pin update"
command. This is especially efficient when the content of two pins (their DAGs)
are similar.

Unlike the "pin update" command in the ipfs daemon, this will not unpin the
existing item from the cluster. Please run "pin rm" for that.
`,
					ArgsUsage: "<existing-CID> <new-CID|Path>",
					Flags: []cli.Flag{
						cli.StringFlag{
							Name:  "name, n",
							Value: "",
							Usage: "Sets a name for this updated pin",
						},
						cli.StringFlag{
							Name:  "expire-in",
							Usage: "Duration after which the pin should be unpinned automatically after updating",
						},
						cli.BoolFlag{
							Name:  "no-status, ns",
							Usage: "Prevents fetching pin status after updating (faster, quieter)",
						},
						cli.BoolFlag{
							Name:  "wait, w",
							Usage: waitFlagDesc,
						},
						cli.IntFlag{
							Name:  "wait-limit, wl",
							Usage: waitLimitFlagDesc,
						},
						cli.DurationFlag{
							Name:  "wait-timeout, wt",
							Value: 0,
							Usage: waitTimeoutFlagDesc,
						},
					},
					Action: func(c *cli.Context) error {
						from := c.Args().Get(0)
						to := c.Args().Get(1)

						fromCid, err := api.DecodeCid(from)
						checkErr("parsing from Cid", err)

						var expireAt time.Time
						if expireIn := c.String("expire-in"); expireIn != "" {
							d, err := time.ParseDuration(expireIn)
							checkErr("parsing expire-in", err)
							expireAt = time.Now().Add(d)
						}

						opts := api.PinOptions{
							PinUpdate: fromCid,
							Name:      c.String("name"),
							ExpireAt:  expireAt,
						}

						pin, cerr := globalClient.PinPath(ctx, to, opts)
						if cerr != nil {
							formatResponse(c, nil, cerr)
							return nil
						}
						handlePinResponseFormatFlags(
							ctx,
							c,
							pin,
							api.TrackerStatusPinned,
						)
						return nil
					},
				},
				{
					Name:  "ls",
					Usage: "List items in the cluster pinset",
					Description: `
This command will list the CIDs which are tracked by IPFS Cluster and to
which peers they are currently allocated. This list does not include
any monitoring information about the IPFS status of the CIDs, it
merely represents the list of pins which are part of the shared state of
the cluster. For IPFS-status information about the pins, use "status".

The filter only takes effect when listing all pins. The possible values are:
  - all (default)
  - pin (normal pins, recursive or direct)
  - meta-pin (sharded pins)
  - clusterdag-pin (sharding-dag root pins)
  - shard-pin (individual shard pins)
`,
					ArgsUsage: "[CID]",
					Flags: []cli.Flag{
						cli.StringFlag{
							Name:  "filter",
							Usage: "Comma separated list of pin types. See help above.",
							Value: "all",
						},
					},
					Action: func(c *cli.Context) error {
						cidStr := c.Args().First()
						if cidStr != "" {
							ci, err := api.DecodeCid(cidStr)
							checkErr("parsing cid", err)
							resp, cerr := globalClient.Allocation(ctx, ci)
							formatResponse(c, resp, cerr)
						} else {
							var filter api.PinType
							strFilter := strings.Split(c.String("filter"), ",")
							for _, f := range strFilter {
								filter |= api.PinTypeFromString(f)
							}

							allocs := make(chan api.Pin, 1024)
							errCh := make(chan error, 1)
							go func() {
								defer close(errCh)
								errCh <- globalClient.Allocations(ctx, filter, allocs)
							}()
							formatResponse(c, allocs, nil)
							err := <-errCh
							formatResponse(c, nil, err)
						}
						return nil
					},
				},
			},
		},
		{
			Name:  "status",
			Usage: "Retrieve the status of tracked items",
			Description: `
This command retrieves the status of the CIDs tracked by IPFS
Cluster, including which member is pinning them and any errors.
If one of several CIDs are provided, the status will be only fetched
for a single item.  Metadata CIDs are included in the status response.

When the --local flag is passed, it will only fetch the status from the
contacted cluster peer. By default, status will be fetched from all peers.

When the --filter flag is passed, it will only fetch the peer information
where status of the pin matches at least one of the filter values (a comma
separated list). The following are valid status values:

` + trackerStatusAllString(),
			ArgsUsage: "[CID1] [CID2]...",
			Flags: []cli.Flag{
				localFlag(),
				cli.StringFlag{
					Name:  "filter",
					Usage: "comma-separated list of filters",
				},
			},
			Action: func(c *cli.Context) error {
				cidsStr := c.Args()
				cids := make([]api.Cid, len(cidsStr))
				for i, cStr := range cidsStr {
					ci, err := api.DecodeCid(cStr)
					checkErr("parsing cid", err)
					cids[i] = ci
				}
				out := make(chan api.GlobalPinInfo, 1024)
				chErr := make(chan error, 1)
				go func() {
					defer close(chErr)

					if len(cids) == 1 {
						resp, cerr := globalClient.Status(ctx, cids[0], c.Bool("local"))
						out <- resp
						chErr <- cerr
						close(out)
					} else if len(cids) > 1 {
						chErr <- globalClient.StatusCids(ctx, cids, c.Bool("local"), out)
					} else {
						filterFlag := c.String("filter")
						filter := api.TrackerStatusFromString(c.String("filter"))
						if filter == api.TrackerStatusUndefined && filterFlag != "" {
							checkErr("parsing filter flag", errors.New("invalid filter name"))
						}
						chErr <- globalClient.StatusAll(ctx, filter, c.Bool("local"), out)
					}
				}()

				formatResponse(c, out, nil)
				err := <-chErr
				formatResponse(c, nil, err)
				return nil
			},
		},
		{
			Name:  "recover",
			Usage: "Recover tracked items in error state",
			Description: `
This command asks Cluster peers to re-track or re-forget CIDs in
error state, usually because the IPFS pin or unpin operation has failed.

The command will wait for any operations to succeed and will return the status
of the item upon completion. Note that, when running on the full sets of tracked
CIDs (without argument), it may take a considerably long time.

When the --local flag is passed, it will only trigger recover
operations on the contacted peer (as opposed to on every peer).
`,
			ArgsUsage: "[CID]",
			Flags: []cli.Flag{
				localFlag(),
			},
			Action: func(c *cli.Context) error {
				cidStr := c.Args().First()
				if cidStr != "" {
					ci, err := api.DecodeCid(cidStr)
					checkErr("parsing cid", err)
					resp, cerr := globalClient.Recover(ctx, ci, c.Bool("local"))
					formatResponse(c, resp, cerr)
				} else {
					out := make(chan api.GlobalPinInfo, 1024)
					errCh := make(chan error, 1)
					go func() {
						defer close(errCh)
						errCh <- globalClient.RecoverAll(ctx, c.Bool("local"), out)
					}()
					formatResponse(c, out, nil)
					err := <-errCh
					formatResponse(c, nil, err)
				}
				return nil
			},
		},

		{
			Name:  "version",
			Usage: "Retrieve cluster version",
			Description: `
This command retrieves the IPFS Cluster version and can be used
to check that it matches the CLI version (shown by -v).
`,
			ArgsUsage: " ",
			Flags:     []cli.Flag{},
			Action: func(c *cli.Context) error {
				resp, cerr := globalClient.Version(ctx)
				formatResponse(c, resp, cerr)
				return nil
			},
		},
		{
			Name:        "health",
			Usage:       "Cluster monitoring information",
			Description: "Cluster monitoring information",
			Subcommands: []cli.Command{
				{
					Name:  "graph",
					Usage: "create a graph displaying connectivity of cluster peers",
					Description: `
This command queries all connected cluster peers and their ipfs peers to generate a
graph of the connections.  Output is a dot file encoding the cluster's connection state.
`,
					Flags: []cli.Flag{
						cli.StringFlag{
							Name:  "file, f",
							Value: "",
							Usage: "sets an output dot-file for the connectivity graph",
						},
						cli.BoolFlag{
							Name:  "all-ipfs-peers",
							Usage: "causes the graph to mark nodes for ipfs peers not directly in the cluster",
						},
					},
					Action: func(c *cli.Context) error {
						resp, cerr := globalClient.GetConnectGraph(ctx)
						if cerr != nil {
							formatResponse(c, resp, cerr)
							return nil
						}
						var w io.WriteCloser
						var err error
						outputPath := c.String("file")
						if outputPath == "" {
							w = os.Stdout
						} else {
							w, err = os.Create(outputPath)
							checkErr("creating output file", err)
						}
						defer w.Close()
						err = makeDot(resp, w, c.Bool("all-ipfs-peers"))
						checkErr("printing graph", err)

						return nil
					},
				},
				{
					Name:  "metrics",
					Usage: "List latest metrics logged by this peer",
					Description: `
This commands displays the latest valid metrics of the given type logged
by this peer for all current cluster peers.

If no argument is provided, the command retrieves all currently existing metric types.

Currently supported metrics depend on the informer component used,
but usually are:

- freespace
- ping
`,
					ArgsUsage: "<metric name>",
					Action: func(c *cli.Context) error {
						metric := c.Args().First()
						if metric == "" {
							resp, cerr := globalClient.MetricNames(ctx)
							formatResponse(c, resp, cerr)
							return nil
						}

						resp, cerr := globalClient.Metrics(ctx, metric)
						formatResponse(c, resp, cerr)
						return nil
					},
				},
				{
					Name:  "alerts",
					Usage: "List the latest expired metric alerts",
					Description: `
This command provides a list of "alerts" that the cluster has seen.

An alert is triggered when one of the metrics seen for a peer expires, and no
new metrics have been received.

Different alerts may be handled in different ways. i.e. ping alerts may
trigger automatic repinnings if configured.
`,
					Action: func(c *cli.Context) error {
						resp, cerr := globalClient.Alerts(ctx)
						formatResponse(c, resp, cerr)
						return nil
					},
				},
				{
					Name:  "bandwidth",
					Usage: "Lists bandwidth stats for libp2p protocols",
					Description: `
This command lists information about bytes sent, received and current bandwidth
rates for each libp2p protocol that the peer uses.
`,
					Action: func(c *cli.Context) error {
						resp, cerr := globalClient.BandwidthByProtocol(ctx)
						formatResponse(c, resp, cerr)
						return nil
					},
				},
			},
		},
		{
			Name:        "ipfs",
			Usage:       "Manage IPFS daemon",
			Description: "Manage IPFS daemon",
			Subcommands: []cli.Command{
				{
					Name:  "gc",
					Usage: "run garbage collection on IPFS repos of cluster peers",
					Description: `
This command will instruct current Cluster peers to run "repo gc" on their
respective IPFS daemons.

When --local flag is passed, it will garbage collect only on the local IPFS
deamon, otherwise on all IPFS daemons.
`,
					Flags: []cli.Flag{
						localFlag(),
					},
					Action: func(c *cli.Context) error {
						resp, cerr := globalClient.RepoGC(ctx, c.Bool("local"))
						formatResponse(c, resp, cerr)
						return nil
					},
				},
			},
		},
		{
			Name:      "commands",
			Usage:     "List all commands",
			ArgsUsage: " ",
			Hidden:    true,
			Action: func(c *cli.Context) error {
				walkCommands(c.App.Commands, "ipfs-cluster-ctl")
				return nil
			},
		},
	}

	err := app.Run(os.Args)
	if err != nil {
		os.Exit(1)
	}
}

func localFlag() cli.BoolFlag {
	return cli.BoolFlag{
		Name:  "local",
		Usage: "run operation only on the contacted peer",
	}
}

func walkCommands(cmds []cli.Command, parentHelpName string) {
	for _, c := range cmds {
		h := c.HelpName
		// Sometimes HelpName is empty
		if h == "" {
			h = fmt.Sprintf("%s %s", parentHelpName, c.FullName())
		}
		fmt.Println(h)
		walkCommands(c.Subcommands, h)
	}
}

func formatResponse(c *cli.Context, resp interface{}, err error) {
	enc := c.GlobalString("encoding")
	if resp == nil && err == nil {
		return
	}

	if err != nil {
		cerr, ok := err.(api.Error)
		if !ok {
			checkErr("", err)
		}
		switch enc {
		case "text":
			textFormatPrintError(cerr)
		case "json":
			jsonFormatPrint(cerr)
		default:
			checkErr("", errors.New("unsupported encoding selected"))
		}
		if cerr.Code == 0 {
			os.Exit(1) // problem with the call
		} else {
			os.Exit(2) // call went fine, response has an error
		}
	}

	switch enc {
	case "text":
		textFormatObject(resp)
	case "json":
		jsonFormatObject(resp)
	default:
		checkErr("", errors.New("unsupported encoding selected"))
	}
}

func parseCredentials(userInput string) (string, string) {
	credentials := strings.SplitN(userInput, ":", 2)
	switch len(credentials) {
	case 1:
		// only username passed in (with no trailing `:`), return empty password
		return credentials[0], ""
	case 2:
		return credentials[0], credentials[1]
	default:
		err := fmt.Errorf("invalid <username>[:<password>] input")
		checkErr("parsing credentials", err)
		return "", ""
	}
}

func handlePinResponseFormatFlags(
	ctx context.Context,
	c *cli.Context,
	pin api.Pin,
	target api.TrackerStatus,
) {

	var status api.GlobalPinInfo
	var cerr error

	if c.Bool("wait") {
		var limit int
		if c.IsSet("wait-limit") {
			limit = c.Int("wait-limit")
		} else {
			limit = 0
			if target == api.TrackerStatusPinned {
				limit = pin.ReplicationFactorMin
			}
		}
		status, cerr = waitFor(pin.Cid, target, c.Duration("wait-timeout"), limit)
		checkErr("waiting for pin status", cerr)
	}

	if c.Bool("no-status") {
		formatResponse(c, pin, nil)
		return
	}

	if !status.Defined() { // no status from "wait"
		time.Sleep(time.Second)
		status, cerr = globalClient.Status(ctx, pin.Cid, false)
	}
	formatResponse(c, status, cerr)
}

func waitFor(
	ci api.Cid,
	target api.TrackerStatus,
	timeout time.Duration,
	limit int,
) (api.GlobalPinInfo, error) {

	ctx := context.Background()

	if timeout > defaultWaitCheckFreq {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, timeout)
		defer cancel()
	}

	fp := client.StatusFilterParams{
		Cid:       ci,
		Local:     false,
		Target:    target,
		CheckFreq: defaultWaitCheckFreq,
		Limit:     limit,
	}

	return client.WaitFor(ctx, globalClient, fp)
}

func parseMetadata(metadata []string) map[string]string {
	metadataMap := make(map[string]string)
	for _, str := range metadata {
		parts := strings.SplitN(str, "=", 2)
		if len(parts) != 2 {
			checkErr("parsing metadata", errors.New("metadata were not in the format key=value"))
		}
		metadataMap[parts[0]] = parts[1]
	}

	return metadataMap
}

// func setupTracing(config tracingConfig) {
// 	if !config.Enable {
// 		return
// 	}

// 	agentEndpointURI := "0.0.0.0:6831"
// 	collectorEndpointURI := "http://0.0.0.0:14268"

// 	if config.JaegerAgentEndpoint != "" {
// 		agentEndpointURI = config.JaegerAgentEndpoint
// 	}
// 	if config.JaegerCollectorEndpoint != "" {
// 		collectorEndpointURI = config.JaegerCollectorEndpoint
// 	}

// 	je, err := jaeger.NewExporter(jaeger.Options{
// 		AgentEndpoint:     agentEndpointURI,
// 		CollectorEndpoint: collectorEndpointURI,
// 		ServiceName:       "ipfs-cluster-ctl",
// 	})
// 	if err != nil {
// 		log.Fatalf("Failed to create the Jaeger exporter: %v", err)
// 	}
// 	// Register/enable the trace exporter
// 	trace.RegisterExporter(je)

//		// For demo purposes, set the trace sampling probability to be high
//		trace.ApplyConfig(trace.Config{DefaultSampler: trace.ProbabilitySampler(1.0)})
//	}
func writeChunksFromChannel(chunks <-chan []byte, outdir, filename string) error {
	// Ensure the output directory exists
	if err := os.MkdirAll(outdir, 0755); err != nil {
		return err
	}

	outpath := filepath.Join(outdir, filename)
	f, err := os.Create(outpath)
	if err != nil {
		return err
	}
	defer f.Close()

	for chunk := range chunks {
		if _, err := f.Write(chunk); err != nil {
			return err
		}
	}

	fmt.Printf("File successfully written to %s\n", outpath)
	return nil
}
func doTheProcess(nn string) []Chunk {
	parsedData, _ := ConvertStringToJSON(nn)
	cidss := make([]Chunk, 0)
	for key, value := range parsedData {
		// if the get node format do not contain data then we will be passing through the nodes inside each shard

		ke, _ := strconv.Atoi(key)
		// Print the CID value from the nested map
		if Cid, exists := value["/"]; exists {
			ch := Chunk{index: ke, cid: Cid}
			cidss = append(cidss, ch)
			sort.Slice(cidss, func(i, j int) bool {
				return cidss[i].index < cidss[j].index
			})

			//GetBytesFromData(nnn)

		}
	}
	return cidss
}

type Chunk struct {
	cid   string
	index int
}

// ConvertStringToJSON parses the input string and converts it to JSON.
func ConvertStringToJSON(input string) (Data, error) {
	// Define a variable to hold the parsed JSON data
	var result Data

	// Parse the input string into JSON format
	err := json.Unmarshal([]byte(input), &result)
	if err != nil {
		return nil, err
	}

	return result, nil
}

type Data map[string]map[string]string
type DataChunk struct {
	Dataa struct {
		Slash struct {
			Bytes string `json:"bytes"`
		} `json:"/"`
	} `json:"Data"`
}
type pinwithmeta struct {
	pin   api.Pin
	index int
	cids  []string
}

func getShardNumber(pinName string) (int, string, error) {
	// Assuming the format of pin.Name() is something like "xxx-shard-i"
	parts := strings.Split(pinName, "-shard-")
	if len(parts) < 2 {
		return -1, "", fmt.Errorf("invalid shard format 1")
	}
	// Convert shard number (i) to integer
	num1 := strings.Split(pinName, ")-")
	if len(num1) < 2 {
		return -1, "", fmt.Errorf("invalid shard format 2")
	}
	num11 := num1[1]
	if strings.Contains(pinName, "Rep") {
		num2 := strings.Split(num11, "Rep")
		if len(num2) < 2 {
			return -1, "", fmt.Errorf("invalid shard format 3")
		}
		num, err := strconv.Atoi(num2[0])
		name := parts[0]
		fmt.Fprintf(os.Stdout, "getShardNumber : name is %s and number is : %d \n", name, num)
		return num, name, err
	} else {
		num, err := strconv.Atoi(num11)
		name := parts[0]
		fmt.Fprintf(os.Stdout, "getShardNumber : name is %s and number is : %d \n", name, num)
		return num, name, err
	}
}
func sortRepairShardsByIndex(repairShards []pinwithmeta) {
	// Sorting c.repairShards slice by index field in increasing order
	sort.Slice(repairShards, func(i, j int) bool {
		return repairShards[i].index < repairShards[j].index
	})
}
func RetrieveCids(ctx context.Context, pinwm pinwithmeta) []Chunk {
	ipfs := globalClient.IPFS(ctx)
	var node map[string]interface{}
	ipfs.DagGet(pinwm.pin.Cid.String(), &node)
	// Marshal node to JSON string
	nodeBytes, err := json.Marshal(node)
	if err != nil {
		log.Fatal(err)
	}

	nodeStr := string(nodeBytes)
	cids := doTheProcess(nodeStr)
	return cids
}
func RetrieveOriginal(ctx context.Context, pinsOfFile []api.Pin, file os.File, filesize uint64) {
	ii := 0
	var f1, f2 string
	var or, par int
	var written uint64
	repairShards := make([]pinwithmeta, 0)
	for _, pinn := range pinsOfFile {
		fmt.Printf("Pin %s:\n", pinn.Name)
		if ii == 0 {
			f1 = strings.Split(pinn.Name, "(")[1]
			f2 = strings.Split(f1, ")")[0]
			or, _ = strconv.Atoi(strings.Split(f2, ",")[0])
			par, _ = strconv.Atoi(strings.Split(f2, ",")[1])
			fmt.Printf("Original is %d and parity is %d \n", or, par)
			ii++
		}
		pinnShardNum, _, err := getShardNumber(pinn.Name)
		if err != nil {
			fmt.Println("Error:", err)
			continue
		}
		if pinnShardNum <= or {
			pinnn := pinwithmeta{pin: pinn, index: pinnShardNum, cids: make([]string, 0)}
			repairShards = append(repairShards, pinnn)
		}

	}
	for _, repairShard := range repairShards {
		fmt.Printf("Repair shard of index : %d \n", repairShard.index)
	}
	// Sort repairShard by Index in ascending order
	sortRepairShardsByIndex(repairShards)
	for _, repairShard := range repairShards {
		fmt.Printf("Repair shard of index : %d \n", repairShard.index)
	}
	// Do the retrieval depending on the strategy
	ipfs := globalClient.IPFS(ctx)
	var muu sync.Mutex
	var wgg sync.WaitGroup
	wgg.Add(or)
	ret := 0
	for i, pinwm := range repairShards {
		go func(pinwm pinwithmeta, i int) {
			cidss := RetrieveCids(ctx, pinwm)
			muu.Lock()
			if ret < or {
				ret++
				for j, _ := range cidss {
					repairShards[i].cids = append(repairShards[i].cids, cidss[j].cid)
				}
				wgg.Done()
			} else {
				for j, _ := range cidss {
					repairShards[i].cids = append(repairShards[i].cids, cidss[j].cid)
				}
			}
			muu.Unlock()

		}(pinwm, i)
	}
	wgg.Wait()
	k := 0
	repairShards = repairShards[:or]
	times := len(repairShards[k].cids)
	//open gourotines to retrieve data in parallel
	wg := new(sync.WaitGroup)
	mu := new(sync.Mutex)
	for i := 0; i < times; i++ {
		retrieved := 0
		reconstructshards := make([][]byte, or)
		wg.Add(or)
		for _, shard := range repairShards {
			if len(shard.cids) > 0 {
				go func(i int, shard pinwithmeta) {

					cidStr := shard.cids[i]
					reader, err := ipfs.Cat(cidStr)
					if err != nil {
						log.Fatal(err)
					}
					defer reader.Close()

					// Read the entire file into memory
					bytess, err := io.ReadAll(reader)
					if err != nil {
						log.Fatal(err)
					}
					//bytess, _ := ipfs.BlockGet(shard.cids[i])
					fmt.Printf("Ask for : %s with length : %d \n", shard.cids[i], len(bytess))
					mu.Lock()
					if retrieved < or {
						retrieved++
						reconstructshards[(shard.index-1)%(or+par)] = bytess
						mu.Unlock()
						wg.Done()
					} else {
						mu.Unlock()
					}
				}(i, shard)
			}
		}
		wg.Wait()
		//twrite := make([]byte, 0)
		for i, shard := range reconstructshards {
			if i < or {
				if written+uint64(len(shard)) <= filesize {
					file.Write(shard)
					written += uint64(len(shard))
				} else {
					towrite := shard[0 : filesize-written]
					file.Write(towrite)
					return
				}
			}
		}
	}
	return
}
func RetrieveRW(ctx context.Context, pinsOfFile []api.Pin, file os.File, filesize uint64) (time.Duration, time.Duration, time.Duration) {
	ii := 0
	var f1, f2 string
	var or, par int
	var written uint64
	var timeinternal, downloadtime, reconstructiontime time.Duration
	start1 := time.Now()
	repairShards := make([]pinwithmeta, 0)
	for _, pinn := range pinsOfFile {
		fmt.Printf("Pin %s:\n", pinn.Name)
		if ii == 0 {
			f1 = strings.Split(pinn.Name, "(")[1]
			f2 = strings.Split(f1, ")")[0]
			or, _ = strconv.Atoi(strings.Split(f2, ",")[0])
			par, _ = strconv.Atoi(strings.Split(f2, ",")[1])
			fmt.Printf("Original is %d and parity is %d \n", or, par)
			ii++
		}
		pinnShardNum, _, err := getShardNumber(pinn.Name)
		if err != nil {
			fmt.Println("Error:", err)
			continue
		}
		pinnn := pinwithmeta{pin: pinn, index: pinnShardNum, cids: make([]string, 0)}
		repairShards = append(repairShards, pinnn)

	}
	for _, repairShard := range repairShards {
		fmt.Printf("Repair shard of index : %d \n", repairShard.index)
	}
	// Sort repairShard by Index in ascending order
	sortRepairShardsByIndex(repairShards)
	for _, repairShard := range repairShards {
		fmt.Printf("Repair shard of index : %d \n", repairShard.index)
	}
	timeinternal = time.Since(start1)
	start2 := time.Now()
	// Do the retrieval depending on the strategy
	ipfs := globalClient.IPFS(ctx)
	shards := make(map[int][][]byte)
	var muu sync.Mutex
	var wgg sync.WaitGroup
	wgg.Add(or)
	reconstruct := false
	ret := 0
	for i, pinwm := range repairShards {
		go func(pinwm pinwithmeta, i int) {
			cidss := RetrieveCids(ctx, pinwm)
			sharddata := make([][]byte, 0)
			for _, cid := range cidss {
				reader, err := ipfs.Cat(cid.cid)
				if err != nil {
					log.Fatal(err)
				}

				// Read the entire file into memory
				bytess, err := io.ReadAll(reader)
				if err != nil {
					log.Fatal(err)
				}
				sharddata = append(sharddata, bytess)
				reader.Close()
			}
			muu.Lock()
			if ret < or {
				if !reconstruct && (pinwm.index-1)%(or+par) >= or {
					reconstruct = true
				}
				ret++
				shards[(pinwm.index-1)%(or+par)] = sharddata
				wgg.Done()
			}
			muu.Unlock()

		}(pinwm, i)
	}
	wgg.Wait()
	//repair if retrieved parity data
	for i, shard := range shards {
		fmt.Printf("Shard %d of length %d \n", i, len(shard))
	}
	downloadtime = time.Since(start2)
	towriteshards := make([][]byte, or)
	//reconstruction phase add code
	if reconstruct {
		start3 := time.Now()
		fmt.Printf("reconstruction done!!!! \n")
		nbchunks := 0
		enc, _ := reedsolomon.New(or, par)
		for _, shard := range shards {
			nbchunks += len(shard)
			break
		}
		var reconstructchunks [][]byte
		for i := 0; i < nbchunks; i++ {
			reconstructchunks = make([][]byte, or+par)
			for index, shard := range shards {
				reconstructchunks[index] = shard[i]
			}
			//do the reconstruction
			enc.Reconstruct(reconstructchunks)
			for j, chunk := range reconstructchunks {
				if j < or {
					towriteshards[j] = append(towriteshards[j], chunk...)
				}
			}
		}
		reconstructiontime = time.Since(start3)
		for _, sh := range towriteshards {
			if written+uint64(len(sh)) <= filesize {
				file.Write(sh)
				written += uint64(len(sh))
			} else {
				towrite := sh[0 : filesize-written]
				file.Write(towrite)
				return timeinternal, downloadtime, reconstructiontime
			}
		}
	} else {
		reconstructiontime = 0
		fmt.Printf("original data retrieved !!!! \n")
		keys := make([]int, 0, len(shards))
		for k := range shards {
			keys = append(keys, k)
		}

		// 2. Sort keys from lowest to highest
		sort.Ints(keys)

		// 3. Concatenate values in order
		for _, k := range keys {
			for _, chunk := range shards[k] {
				if written+uint64(len(chunk)) <= filesize {
					file.Write(chunk)
					written += uint64(len(chunk))
				} else {
					towrite := chunk[0 : filesize-written]
					file.Write(towrite)
					return timeinternal, downloadtime, reconstructiontime
				}
			}
		}
	}
	return timeinternal, downloadtime, reconstructiontime
}
*/

// The ipfs-cluster-ctl application.
package main

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/klauspost/reedsolomon"
	"io"
	"log"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/ipfs-cluster/ipfs-cluster/api"
	"github.com/ipfs-cluster/ipfs-cluster/api/rest/client"

	logging "github.com/ipfs/go-log/v2"
	peer "github.com/libp2p/go-libp2p/core/peer"
	ma "github.com/multiformats/go-multiaddr"

	uuid "github.com/google/uuid"
	cli "github.com/urfave/cli"
)

const programName = `ipfs-cluster-ctl`

// Version is the cluster-ctl tool version. It should match
// the IPFS cluster's version
const Version = "1.1.2"

var (
	defaultHost          = "/ip4/127.0.0.1/tcp/9094"
	defaultTimeout       = 0
	defaultWaitCheckFreq = time.Second
	defaultAddParams     = api.DefaultAddParams()
)

var logger = logging.Logger("cluster-ctl")

var globalClient client.Client

// Description provides a short summary of the functionality of this tool
var Description = fmt.Sprintf(`
%s is a tool to manage IPFS Cluster nodes.

Use "%s help" to list all available commands and
"%s help <command>" to get usage information for a
specific one.

%s uses the IPFS Cluster API to perform requests and
display responses in a user-readable format. The location of the IPFS
Cluster server is assumed to be %s, but can be configured
with the --host option. If several multiaddresses are specified 
(comma-separated), requests will be sent to the first one and fail-over 
over to the others. This also works for dns-based addresses which resolve
to multiple values.

To use the secure libp2p-http API endpoint, use "--host" with 
the full cluster libp2p listener address, including the "/p2p/<peerID>"
part, or a /dnsaddr that resolves to it. Provide the cluster secret with 
--secret as needed.

For feedback, bug reports or any additional information, visit
https://github.com/ipfs-cluster/ipfs-cluster.
`,
	programName,
	programName,
	programName,
	programName,
	defaultHost)

var (
	waitFlagDesc        = "Wait for the pin to reach the minimum replication factor before returning"
	waitLimitFlagDesc   = "How many peers should reach the desired status to finish waiting"
	waitTimeoutFlagDesc = "How long to --wait (in seconds). Default: forever"
)

// type peerAddBody struct {
// 	Addr string `json:"peer_multiaddress"`
// }

func out(m string, a ...interface{}) {
	fmt.Fprintf(os.Stderr, m, a...)
}

// checkErr is a helper function to check for errors and exit. formatResponse() does its own error handling for api.Error responses.
func checkErr(doing string, err error) {
	if err != nil {
		out("error %s: %s\n", doing, err)
		switch {
		case errors.Is(err, context.DeadlineExceeded):
			os.Exit(62) // ETIME
		case errors.Is(err, context.Canceled):
			os.Exit(125) // ECANCELED
		default:
			os.Exit(1)
		}
	}
}

func main() {
	ctx := context.Background()

	app := cli.NewApp()
	app.Name = programName
	app.Usage = "CLI for IPFS Cluster"
	app.Description = Description
	app.Version = Version
	app.Flags = []cli.Flag{
		cli.StringFlag{
			Name:  "host, l",
			Value: defaultHost,
			Usage: `API endpoint multiaddresses (comma-separated)`,
		},
		cli.StringFlag{
			Name:  "secret",
			Value: "",
			Usage: "cluster secret (32 byte pnet-key) as needed. Only when using the LibP2P endpoint",
		},
		cli.BoolFlag{
			Name:  "https, s",
			Usage: "use https to connect to the API",
		},
		cli.BoolFlag{
			Name:  "no-check-certificate",
			Usage: "do not verify server TLS certificate. only valid with --https flag",
		},
		cli.StringFlag{
			Name:  "encoding, enc",
			Value: "text",
			Usage: "output format encoding [text, json]",
		},
		cli.IntFlag{
			Name:  "timeout, t",
			Value: defaultTimeout,
			Usage: "number of seconds to wait before timing out a request",
		},
		cli.BoolFlag{
			Name:  "debug, d",
			Usage: "set debug log level",
		},
		cli.StringFlag{
			Name: "basic-auth",
			Usage: `<username>[:<password>] specify BasicAuth credentials for server that
requires authorization. implies --https, which you can disable with --force-http`,
			EnvVar: "CLUSTER_CREDENTIALS",
		},
		cli.BoolFlag{
			Name:  "force-http, f",
			Usage: "force HTTP. only valid when using BasicAuth",
		},
	}

	app.Before = func(c *cli.Context) error {
		cfg := &client.Config{}

		if c.Bool("debug") {
			logging.SetLogLevel("cluster-ctl", "debug")
			logging.SetLogLevel("apitypes", "debug")
			cfg.LogLevel = "debug"
			logger.Debug("debug level enabled")
		}

		if hexSecret := c.String("secret"); hexSecret != "" {
			secret, err := hex.DecodeString(hexSecret)
			checkErr("parsing secret", err)
			cfg.ProtectorKey = secret
		}

		cfg.Timeout = time.Duration(c.Int("timeout")) * time.Second

		cfg.SSL = c.Bool("https")
		cfg.NoVerifyCert = c.Bool("no-check-certificate")
		user, pass := parseCredentials(c.String("basic-auth"))
		cfg.Username = user
		cfg.Password = pass
		if user != "" && !cfg.SSL && !c.Bool("force-http") {
			logger.Warn("SSL automatically enabled with basic auth credentials. Set \"force-http\" to disable")
			cfg.SSL = true
		}

		enc := c.String("encoding")
		if enc != "text" && enc != "json" {
			checkErr("", errors.New("unsupported encoding"))
		}

		var configs []*client.Config
		var err error
		for _, addr := range strings.Split(c.String("host"), ",") {
			multiaddr, err := ma.NewMultiaddr(addr)
			checkErr("parsing host multiaddress", err)

			if client.IsPeerAddress(multiaddr) && c.Bool("https") {
				logger.Warn("Using libp2p-http for %s. The https flag will be ignored for this connection", addr)
			}

			var cfgs []*client.Config

			// We can auto round-robin on DNS records when using
			// libp2p-http or not using SSL. When using SSL we
			// cannot use the resolve-IPs directly.
			if client.IsPeerAddress(multiaddr) || !cfg.SSL {
				cfgs, err = cfg.AsTemplateForResolvedAddress(ctx, multiaddr)
			} else {
				cfgs = cfg.AsTemplateFor([]ma.Multiaddr{multiaddr})
			}
			checkErr("creating configs", err)
			configs = append(configs, cfgs...)
		}

		retries := len(configs)
		globalClient, err = client.NewLBClient(&client.Failover{}, configs, retries)
		checkErr("creating API client", err)

		// TODO: need to figure out best way to configure tracing for ctl
		// leaving the following as it is still useful for local debugging.
		// tracingCfg := &observations.Config{}
		// tracingCfg.Default()
		// tracingCfg.EnableTracing = true
		// tracingCfg.TracingServiceName = "cluster-ctl"
		// tracingCfg.TracingSamplingProb = 1
		// tracer = observations.SetupTracing(tracingCfg)
		return nil
	}
	app.After = func(c *cli.Context) error {
		// TODO: need to figure out best way to configure tracing for ctl
		// leaving the following as it is still useful for local debugging.
		// tracer.Flush()
		return nil
	}

	app.Commands = []cli.Command{
		{
			Name:  "id",
			Usage: "Retrieve peer information",
			Description: `
This command displays information about the peer that the tool is contacting
(usually running in localhost).
`,
			Flags: []cli.Flag{},
			Action: func(c *cli.Context) error {
				resp, cerr := globalClient.ID(ctx)
				formatResponse(c, resp, cerr)
				return nil
			},
		},
		{
			Name:        "peers",
			Usage:       "List and manage IPFS Cluster peers",
			Description: "List and manage IPFS Cluster peers",
			Subcommands: []cli.Command{
				{
					Name:  "ls",
					Usage: "list the nodes participating in the IPFS Cluster",
					Description: `
This command provides a list of the ID information of all the peers in the Cluster.
`,
					Flags:     []cli.Flag{},
					ArgsUsage: " ",
					Action: func(c *cli.Context) error {
						out := make(chan api.ID, 1024)
						errCh := make(chan error, 1)
						go func() {
							defer close(errCh)
							errCh <- globalClient.Peers(ctx, out)
						}()
						formatResponse(c, out, nil)
						err := <-errCh
						formatResponse(c, nil, err)
						return nil
					},
				},
				{
					Name:  "rm",
					Usage: "remove a peer from the Cluster",
					Description: `
This command removes a peer from the cluster. If the peer is online, it will
automatically shut down. All other cluster peers should be online for the
operation to succeed, otherwise some nodes may be left with an outdated list of
cluster peers.
`,
					ArgsUsage: "<peer ID>",
					Flags:     []cli.Flag{},
					Action: func(c *cli.Context) error {
						pid := c.Args().First()
						p, err := peer.Decode(pid)
						checkErr("parsing peer ID", err)
						cerr := globalClient.PeerRm(ctx, p)
						formatResponse(c, nil, cerr)
						return nil
					},
				},
			},
		},
		{
			Name:      "add",
			Usage:     "Add a file or directory to ipfs and pin it in the cluster",
			ArgsUsage: "<path>",
			Description: `
Add allows to add and replicate content to several ipfs daemons, performing
a Cluster Pin operation on success. It takes elements from local paths as
well as from web URLs (accessed with a GET request). Providing several
arguments will automatically set --wrap-in-directory.

Cluster "add" works, by default, just like "ipfs add" and has similar options
in terms of DAG layout, chunker, hash function etc. It also supports adding
CAR files directly (--format car), as long as they have a single root. When
adding CAR files, all the options related to dag-building are ignored.

Added content will be allocated and sent block by block to the peers that
should pin it (among which may not necessarily be the local ipfs daemon).
Once all the blocks have arrived, they will be "cluster-pinned". This makes 
cluster add slower than a local ipfs add, but the result is a fully replicated
on completion. If you prefer faster adding, use the --local flag to add 
directly to the local IPFS node and pin in the destinations after that. 
Note that the local IPFS node may not be among the destinations, which will
leave the unpinned content in it.

Optional replication-min and replication-max factors can be provided: -1 means
"pin everywhere" and 0 means use cluster's default setting (i.e., replication
factor set in config). Positive values indicate how many peers should pin this
content.
`,
			/*
				Cluster Add supports handling huge files and sharding the resulting DAG among
				several ipfs daemons (--shard). In this case, a single ipfs daemon will not
				contain the full dag, but only parts of it (shards). Desired shard size can
				be provided with the --shard-size flag.

				We recommend setting a --name for sharded pins. Otherwise, it will be
				automatically generated.
			*/
			Flags: []cli.Flag{
				cli.BoolFlag{
					Name:  "recursive, r",
					Usage: "Add directory paths recursively",
				},
				cli.BoolFlag{
					Name:  "quiet, q",
					Usage: "Write only hashes to output (one per line)",
				},
				cli.BoolFlag{
					Name:  "quieter, Q",
					Usage: "Write only final hash to output",
				},
				cli.BoolFlag{
					Name:  "no-stream",
					Usage: "Buffer output locally. Produces a valid JSON array with --enc=json.",
				},
				cli.BoolFlag{
					Name:  "local",
					Usage: "Add to local peer but pin normally",
				},
				cli.StringFlag{
					Name:  "name, n",
					Value: defaultAddParams.Name,
					Usage: "Sets a name for this pin",
				},
				cli.IntFlag{
					Name:  "replication-min, rmin",
					Value: defaultAddParams.ReplicationFactorMin,
					Usage: "Sets the minimum replication factor for pinning this file",
				},
				cli.IntFlag{
					Name:  "replication-max, rmax",
					Value: defaultAddParams.ReplicationFactorMax,
					Usage: "Sets the maximum replication factor for pinning this file",
				},
				cli.StringFlag{
					Name:  "expire-in",
					Usage: "Duration after which the pin should be unpinned automatically",
				},
				cli.StringSliceFlag{
					Name:  "metadata",
					Usage: "Pin metadata: key=value. Can be added multiple times",
				},
				cli.StringFlag{
					Name:  "allocations, allocs",
					Usage: "Optional comma-separated list of peer IDs",
				},
				cli.BoolFlag{
					Name:  "no-pin",
					Usage: "Do not pin after adding",
				},
				cli.BoolFlag{
					Name:  "wait",
					Usage: waitFlagDesc,
				},
				cli.DurationFlag{
					Name:  "wait-timeout, wt",
					Value: 0,
					Usage: waitTimeoutFlagDesc,
				},

				cli.BoolFlag{
					Name:  "wrap-with-directory, w",
					Usage: "Wrap a with a directory object",
				},

				cli.StringFlag{
					Name:  "format",
					Value: defaultAddParams.Format,
					Usage: "'unixfs' (add as unixfs DAG), 'car' (import CAR file)",
				},

				cli.StringFlag{
					Name:  "layout",
					Value: defaultAddParams.Layout,
					Usage: "Dag layout to use for dag generation: balanced or trickle",
				},
				cli.BoolFlag{
					Name:  "hidden, H",
					Usage: "Include files that are hidden.  Only takes effect on recursive add",
				},
				cli.StringFlag{
					Name:  "chunker, s",
					Usage: "'size-<size>' or 'rabin-<min>-<avg>-<max>'",
					Value: defaultAddParams.Chunker,
				},
				cli.BoolFlag{
					Name:  "raw-leaves",
					Usage: "Use raw blocks for leaves (experimental)",
				},
				cli.IntFlag{
					Name:  "cid-version",
					Usage: "CID version. Non default implies raw-leaves",
					Value: defaultAddParams.CidVersion,
				},
				cli.StringFlag{
					Name:  "hash",
					Usage: "Hash function to use. Implies cid-version=1",
					Value: defaultAddParams.HashFun,
				},
				cli.BoolFlag{
					Name:  "nocopy",
					Usage: "Add the URL using filestore. Implies raw-leaves. (experimental)",
				},

				// TODO: Uncomment when sharding is supported.
				cli.BoolFlag{
					Name:  "shard",
					Usage: "Break the file into pieces (shards) and distributed among peers",
				},
				cli.Uint64Flag{
					Name:  "shard-size",
					Value: defaultAddParams.ShardSize,
					Usage: "Sets the maximum replication factor for pinning this file",
				},
				// TODO: Figure progress over total bar.
				cli.BoolFlag{
					Name:  "progress, p",
					Usage: "Stream progress data",
				},
				cli.BoolFlag{
					Name:  "c_ec",
					Usage: "Use contigeous layout erasure coding",
				},
				cli.BoolFlag{
					Name:  "s_ec",
					Usage: "Use striped layout erasure coding",
				},
				cli.BoolFlag{
					Name:  "seq",
					Usage: "use this flag to add data sequentially",
				},
				cli.IntFlag{
					Name:  "or",
					Usage: "used to set the original chunks number when using erasure coding",
					Value: defaultAddParams.O,
				},
				cli.IntFlag{
					Name:  "par",
					Usage: "used to set the parity chunks number when using erasure coding",
					Value: defaultAddParams.P,
				},
			},
			Action: func(c *cli.Context) error {
				shard := c.Bool("shard")
				c_ec := c.Bool("c_ec")
				s_ec := c.Bool("s_ec")
				seq := c.Bool("seq")
				original := c.Int("or")
				parity := c.Int("par")
				//if c_ec && s_ec {
				//checkErr("", errors.New("impossible to launch multiple layouts together"))
				//}
				//if s_ec && seq {
				//checkErr("", errors.New("impossible to launch striped data layout with sequential adds"))
				//}
				name := c.String("name")
				if shard && name == "" {
					randName, err := uuid.NewRandom()
					if err != nil {
						return err
					}
					// take only first letters
					name = "sharded-" + strings.Split(randName.String(), "-")[0]
				}

				// Read arguments (paths)
				paths := make([]string, c.NArg())
				for i, path := range c.Args() {
					paths[i] = path
				}

				if len(paths) == 0 {
					checkErr("", errors.New("need at least one path"))
				}

				// Setup AddParams
				p := api.DefaultAddParams()
				p.ReplicationFactorMin = c.Int("replication-min")
				p.ReplicationFactorMax = c.Int("replication-max")
				p.O = original
				p.P = parity
				if seq {
					p.Seq = seq
				}
				if original == 0 || parity == 0 {
					checkErr("", errors.New("Make sure of a valid parameters for erasure coding "))
				}
				if expireIn := c.String("expire-in"); expireIn != "" {
					d, err := time.ParseDuration(expireIn)
					checkErr("parsing expire-in", err)
					p.ExpireAt = time.Now().Add(d)
				}

				p.Metadata = parseMetadata(c.StringSlice("metadata"))
				p.Name = name
				if c.String("allocations") != "" {
					p.UserAllocations = api.StringsToPeers(strings.Split(c.String("allocations"), ","))
				}
				p.NoPin = c.Bool("no-pin")
				p.Format = c.String("format")
				p.Shard = shard || c_ec || s_ec
				p.Cec = c_ec
				p.Sec = s_ec
				p.ShardSize = c.Uint64("shard-size")
				//p.Shard = shard
				//p.ShardSize = c.Uint64("shard-size")
				p.Recursive = c.Bool("recursive")
				p.Local = c.Bool("local")
				p.Layout = c.String("layout")
				p.Chunker = c.String("chunker")
				sizeStr := strings.Split(c.String("chunker"), "-")[1]
				Csize, _ := strconv.Atoi(sizeStr)
				p.Csize = Csize
				p.RawLeaves = c.Bool("raw-leaves")
				p.Hidden = c.Bool("hidden")
				p.Wrap = c.Bool("wrap-with-directory") || len(paths) > 1
				p.CidVersion = c.Int("cid-version")
				p.HashFun = c.String("hash")
				if p.HashFun != defaultAddParams.HashFun {
					p.CidVersion = 1
				}
				if p.CidVersion > 0 {
					p.RawLeaves = true
				}
				p.NoCopy = c.Bool("nocopy")
				if p.NoCopy {
					p.RawLeaves = true
				}

				// Prevent footgun
				if p.Wrap && p.Format == "car" {
					checkErr("", errors.New("only a single CAR file can be added and wrap-with-directory is not supported"))
				}

				out := make(chan api.AddedOutput, 1)
				var wg sync.WaitGroup
				wg.Add(1)
				go func() {
					defer wg.Done()

					var buffered []addedOutputQuiet
					var lastBuf addedOutputQuiet
					var qq = c.Bool("quieter")
					var q = c.Bool("quiet") || qq
					var bufferResults = c.Bool("no-stream")
					for v := range out {
						added := addedOutputQuiet{
							AddedOutput: v,
							quiet:       q,
						}
						lastBuf = added
						if bufferResults {
							buffered = append(buffered, added)
							continue
						}
						if !qq { // print things
							formatResponse(c, added, nil)
						}
					}
					if !lastBuf.AddedOutput.Cid.Defined() {
						return // no elements at all
					}
					if bufferResults { // we buffered.
						if qq { // [last elem]
							formatResponse(c, []addedOutputQuiet{lastBuf}, nil)
						} else { // [all elems]
							formatResponse(c, buffered, nil)
						}
					} else if qq { // we already printed unless Quieter
						formatResponse(c, lastBuf, nil)
					}
					if c.Bool("wait") {
						// In order to wait we need to get the allocation's replication factor.
						// If it errors, we use whatever we set on the request. If we set 0 or -1, then
						// no limit applies so we will wait for all.
						rplMin := p.ReplicationFactorMin
						alloc, err := globalClient.Allocation(ctx, lastBuf.AddedOutput.Cid)
						if err == nil {
							rplMin = alloc.ReplicationFactorMin
						}

						_, werr := waitFor(lastBuf.AddedOutput.Cid, api.TrackerStatusPinned, c.Duration("wait-timeout"), rplMin)
						checkErr("waiting for pin status", werr)
					}
				}()

				cerr := globalClient.Add(ctx, paths, p, out)
				wg.Wait()
				formatResponse(c, nil, cerr)
				return cerr
			},
		},
		//////////////////////////////////////////////READDDD/////////////////////////////////////////////////////
		{
			Name:      "get",
			Usage:     "Get a file or directory from ipfs",
			ArgsUsage: "hash",
			Description: `
Read a file from the system.
`,
			/*
				Cluster Add supports handling huge files and sharding the resulting DAG among
				several ipfs daemons (--shard). In this case, a single ipfs daemon will not
				contain the full dag, but only parts of it (shards). Desired shard size can
				be provided with the --shard-size flag.

				We recommend setting a --name for sharded pins. Otherwise, it will be
				automatically generated.
			*/
			Flags: []cli.Flag{
				&cli.Float64Flag{
					Name:  "interval",
					Usage: "ECWDI timer interval in seconds",
					Value: 1.0,
				},
			},
			Action: func(c *cli.Context) error {
				hash := c.Args().Get(0)
				if hash == "" {
					return fmt.Errorf("hash argument is required")
				}
				cid, err := api.DecodeCid(hash)
				if err != nil {
					return fmt.Errorf("invalid CID: %s", err)
				}

				pinInfo, err := globalClient.Status(ctx, cid, false)
				if err != nil {
					return fmt.Errorf("error getting status for CID: %s", err)
				}

				if len(pinInfo.PeerMap) == 0 {
					fmt.Printf("CID %s is NOT found in the cluster state.\n", cid.String())
					return nil
				}

				fmt.Printf("CID %s IS present in the cluster state on %d peer(s):\n", cid.String(), len(pinInfo.PeerMap))
				for peerID, info := range pinInfo.PeerMap {
					fmt.Printf("- Peer %s: status=%s\n", peerID, info.Status.String())
				}
				//HTTP Request of IPFS ls of the hash
				pin, err := globalClient.Allocation(ctx, cid)
				if err != nil {
					return fmt.Errorf("could not get allocation: %w", err)
				}
				rootCid := pin.Reference.Cid.String()

				ipfs := globalClient.IPFS(ctx)

				// Fetch DAG node from IPFS
				stat, err := ipfs.FilesStat(ctx, "/ipfs/"+rootCid)
				if err != nil {
					log.Fatalf("FilesStat failed: %v", err)
				}

				fmt.Printf("File CID: %s\n", stat.Hash)
				fmt.Printf("File size: %d bytes\n", stat.Size)
				fmt.Printf("Cumulative size (including all blocks): %d bytes\n", stat.CumulativeSize)
				fmt.Printf("Number of blocks: %d\n", stat.Blocks)
				filesize := stat.Size

				if err != nil {
					return fmt.Errorf("could not get allocation: %w", err)
				}
				pinsOfFile := make([]api.Pin, 0)
				// get the name of the file in the cluster dag pin.Name and filter it to get the first name
				firstName := strings.Split(pin.Name, "-clusterDAG")[0]
				fmt.Printf("The first name of the file is %s:\n", firstName)
				shards := make(chan api.Pin)
				go func() {
					err := globalClient.Allocations(ctx, api.ShardType, shards)
					if err != nil {
						fmt.Printf("error getting allocations: %v\n", err)
					}
				}()
				for shard := range shards {
					//if the name of the shard shard.Name do contain the first name of the pin filtered earlier then take it into consideration
					if strings.HasPrefix(shard.Name, firstName+"-shard-") {
						//save this pin in memory
						pinsOfFile = append(pinsOfFile, shard)
					}
				}
				outDir := "."

				// Ensure the directory exists
				os.MkdirAll(outDir, 0755)

				// Construct full file path
				outFile := filepath.Join(outDir, hash)

				// Create the file
				f, errr := os.Create(outFile)
				if errr != nil {
					return fmt.Errorf("failed to create file: %w", errr)
				}
				defer f.Close()

				interval := c.Float64("interval")
				if interval <= 0 {
					return fmt.Errorf("interval must be positive")
				}

				internal, download, recontruction, err := RetrieveECWDI(
					ctx,
					pinsOfFile,
					f,
					filesize,
					interval,
				)

				if err != nil {
					return err
				}

				fmt.Printf(
					"New log reconstruction and verification time is : %s\n",
					recontruction.String(),
				)

				fmt.Printf(
					"Time taken to get the internal nodes on the level before the last one: %s\n",
					internal.String(),
				)

				fmt.Printf(
					"New log download time is : %s\n",
					download.String(),
				)

				return nil
			},
		},
		{
			Name:        "pin",
			Usage:       "Pin and unpin and list items in IPFS Cluster",
			Description: "Pin and unpin and list items in IPFS Cluster",
			Subcommands: []cli.Command{
				{
					Name:  "add",
					Usage: "Pin an item in the cluster",
					Description: `
This command tells IPFS Cluster to start managing a CID. Depending on
the pinning strategy, this will trigger IPFS pin requests. The CID will
become part of the Cluster's state and will tracked from this point.

When the request has succeeded, the command returns the status of the CID
in the cluster and should be part of the list offered by "pin ls".

An optional replication factor can be provided: -1 means "pin everywhere"
and 0 means use cluster's default setting (i.e., replication factor set in
config). Positive values indicate how many peers should pin this content.

An optional allocations argument can be provided, allocations should be a
comma-separated list of peer IDs on which we want to pin. Peers in allocations
are prioritized over automatically-determined ones, but replication factors
would still be respected.
`,
					ArgsUsage: "<CID|Path>",
					Flags: []cli.Flag{
						cli.IntFlag{
							Name:  "replication, r",
							Value: 0,
							Usage: "Sets a custom replication factor (overrides -rmax and -rmin)",
						},
						cli.IntFlag{
							Name:  "replication-min, rmin",
							Value: 0,
							Usage: "Sets the minimum replication factor for this pin",
						},
						cli.IntFlag{
							Name:  "replication-max, rmax",
							Value: 0,
							Usage: "Sets the maximum replication factor for this pin",
						},
						cli.StringFlag{
							Name:  "allocations, allocs",
							Usage: "Optional comma-separated list of peer IDs",
						},
						cli.StringFlag{
							Name:  "name, n",
							Value: "",
							Usage: "Sets a name for this pin",
						},
						cli.StringFlag{
							Name:  "mode",
							Value: "recursive",
							Usage: "Select a way to pin: recursive or direct",
						},
						cli.StringFlag{
							Name:  "expire-in",
							Usage: "Duration after which pin should be unpinned automatically",
						},
						cli.StringSliceFlag{
							Name:  "metadata",
							Usage: "Pin metadata: key=value. Can be added multiple times",
						},
						cli.BoolFlag{
							Name:  "no-status, ns",
							Usage: "Prevents fetching pin status after pinning (faster, quieter)",
						},
						cli.BoolFlag{
							Name:  "wait, w",
							Usage: waitFlagDesc,
						},
						cli.IntFlag{
							Name:  "wait-limit, wl",
							Usage: waitLimitFlagDesc,
						},
						cli.DurationFlag{
							Name:  "wait-timeout, wt",
							Value: 0,
							Usage: waitTimeoutFlagDesc,
						},
					},
					Action: func(c *cli.Context) error {
						arg := c.Args().First()
						rpl := c.Int("replication")
						rplMin := c.Int("replication-min")
						rplMax := c.Int("replication-max")
						if rpl != 0 {
							rplMin = rpl
							rplMax = rpl
						}

						var userAllocs []peer.ID
						if c.String("allocations") != "" {
							allocs := strings.Split(c.String("allocations"), ",")
							for i := range allocs {
								allocs[i] = strings.TrimSpace(allocs[i])
							}
							userAllocs = api.StringsToPeers(allocs)
							if len(userAllocs) != len(allocs) {
								checkErr("decoding allocations", errors.New("some peer IDs could not be decoded"))
							}
						}
						var expireAt time.Time
						if expireIn := c.String("expire-in"); expireIn != "" {
							d, err := time.ParseDuration(expireIn)
							checkErr("parsing expire-in", err)
							expireAt = time.Now().Add(d)
						}

						opts := api.PinOptions{
							ReplicationFactorMin: rplMin,
							ReplicationFactorMax: rplMax,
							Name:                 c.String("name"),
							Mode:                 api.PinModeFromString(c.String("mode")),
							UserAllocations:      userAllocs,
							ExpireAt:             expireAt,
							Metadata:             parseMetadata(c.StringSlice("metadata")),
						}

						pin, cerr := globalClient.PinPath(ctx, arg, opts)
						if cerr != nil {
							formatResponse(c, nil, cerr)
							return nil
						}
						handlePinResponseFormatFlags(
							ctx,
							c,
							pin,
							api.TrackerStatusPinned,
						)
						return nil
					},
				},
				{
					Name:  "rm",
					Usage: "Unpin an item from the cluster",
					Description: `
This command tells IPFS Cluster to no longer manage a CID. This will
trigger unpinning operations in all the IPFS nodes holding the content.

When the request has succeeded, the command returns the status of the CID
in the cluster. The CID should disappear from the list offered by "pin ls",
although unpinning operations in the cluster may take longer or fail.
`,
					ArgsUsage: "<CID|Path>",
					Flags: []cli.Flag{
						cli.BoolFlag{
							Name:  "no-status, ns",
							Usage: "Prevents fetching pin status after unpinning (faster, quieter)",
						},
						cli.BoolFlag{
							Name:  "wait, w",
							Usage: waitFlagDesc,
						},
						cli.IntFlag{
							Name:  "wait-limit, wl",
							Usage: waitLimitFlagDesc,
						},
						cli.DurationFlag{
							Name:  "wait-timeout, wt",
							Value: 0,
							Usage: waitTimeoutFlagDesc,
						},
					},
					Action: func(c *cli.Context) error {
						arg := c.Args().First()
						pin, cerr := globalClient.UnpinPath(ctx, arg)
						if cerr != nil {
							formatResponse(c, nil, cerr)
							return nil
						}
						handlePinResponseFormatFlags(
							ctx,
							c,
							pin,
							api.TrackerStatusUnpinned,
						)
						return nil
					},
				},
				{
					Name:  "update",
					Usage: "Pin a new item based on an existing one",
					Description: `
This command will add a new pin to the cluster taking all the options from an
existing one, including name. This means that the new pin will bypass the
allocation process and will be allocated to the same peers as the existing
one.

The cluster peers will try to Pin the new item on IPFS using the "pin update"
command. This is especially efficient when the content of two pins (their DAGs)
are similar.

Unlike the "pin update" command in the ipfs daemon, this will not unpin the
existing item from the cluster. Please run "pin rm" for that.
`,
					ArgsUsage: "<existing-CID> <new-CID|Path>",
					Flags: []cli.Flag{
						cli.StringFlag{
							Name:  "name, n",
							Value: "",
							Usage: "Sets a name for this updated pin",
						},
						cli.StringFlag{
							Name:  "expire-in",
							Usage: "Duration after which the pin should be unpinned automatically after updating",
						},
						cli.BoolFlag{
							Name:  "no-status, ns",
							Usage: "Prevents fetching pin status after updating (faster, quieter)",
						},
						cli.BoolFlag{
							Name:  "wait, w",
							Usage: waitFlagDesc,
						},
						cli.IntFlag{
							Name:  "wait-limit, wl",
							Usage: waitLimitFlagDesc,
						},
						cli.DurationFlag{
							Name:  "wait-timeout, wt",
							Value: 0,
							Usage: waitTimeoutFlagDesc,
						},
					},
					Action: func(c *cli.Context) error {
						from := c.Args().Get(0)
						to := c.Args().Get(1)

						fromCid, err := api.DecodeCid(from)
						checkErr("parsing from Cid", err)

						var expireAt time.Time
						if expireIn := c.String("expire-in"); expireIn != "" {
							d, err := time.ParseDuration(expireIn)
							checkErr("parsing expire-in", err)
							expireAt = time.Now().Add(d)
						}

						opts := api.PinOptions{
							PinUpdate: fromCid,
							Name:      c.String("name"),
							ExpireAt:  expireAt,
						}

						pin, cerr := globalClient.PinPath(ctx, to, opts)
						if cerr != nil {
							formatResponse(c, nil, cerr)
							return nil
						}
						handlePinResponseFormatFlags(
							ctx,
							c,
							pin,
							api.TrackerStatusPinned,
						)
						return nil
					},
				},
				{
					Name:  "ls",
					Usage: "List items in the cluster pinset",
					Description: `
This command will list the CIDs which are tracked by IPFS Cluster and to
which peers they are currently allocated. This list does not include
any monitoring information about the IPFS status of the CIDs, it
merely represents the list of pins which are part of the shared state of
the cluster. For IPFS-status information about the pins, use "status".

The filter only takes effect when listing all pins. The possible values are:
  - all (default)
  - pin (normal pins, recursive or direct)
  - meta-pin (sharded pins)
  - clusterdag-pin (sharding-dag root pins)
  - shard-pin (individual shard pins)
`,
					ArgsUsage: "[CID]",
					Flags: []cli.Flag{
						cli.StringFlag{
							Name:  "filter",
							Usage: "Comma separated list of pin types. See help above.",
							Value: "all",
						},
					},
					Action: func(c *cli.Context) error {
						cidStr := c.Args().First()
						if cidStr != "" {
							ci, err := api.DecodeCid(cidStr)
							checkErr("parsing cid", err)
							resp, cerr := globalClient.Allocation(ctx, ci)
							formatResponse(c, resp, cerr)
						} else {
							var filter api.PinType
							strFilter := strings.Split(c.String("filter"), ",")
							for _, f := range strFilter {
								filter |= api.PinTypeFromString(f)
							}

							allocs := make(chan api.Pin, 1024)
							errCh := make(chan error, 1)
							go func() {
								defer close(errCh)
								errCh <- globalClient.Allocations(ctx, filter, allocs)
							}()
							formatResponse(c, allocs, nil)
							err := <-errCh
							formatResponse(c, nil, err)
						}
						return nil
					},
				},
			},
		},
		{
			Name:  "status",
			Usage: "Retrieve the status of tracked items",
			Description: `
This command retrieves the status of the CIDs tracked by IPFS
Cluster, including which member is pinning them and any errors.
If one of several CIDs are provided, the status will be only fetched 
for a single item.  Metadata CIDs are included in the status response.

When the --local flag is passed, it will only fetch the status from the
contacted cluster peer. By default, status will be fetched from all peers.

When the --filter flag is passed, it will only fetch the peer information
where status of the pin matches at least one of the filter values (a comma
separated list). The following are valid status values:

` + trackerStatusAllString(),
			ArgsUsage: "[CID1] [CID2]...",
			Flags: []cli.Flag{
				localFlag(),
				cli.StringFlag{
					Name:  "filter",
					Usage: "comma-separated list of filters",
				},
			},
			Action: func(c *cli.Context) error {
				cidsStr := c.Args()
				cids := make([]api.Cid, len(cidsStr))
				for i, cStr := range cidsStr {
					ci, err := api.DecodeCid(cStr)
					checkErr("parsing cid", err)
					cids[i] = ci
				}
				out := make(chan api.GlobalPinInfo, 1024)
				chErr := make(chan error, 1)
				go func() {
					defer close(chErr)

					if len(cids) == 1 {
						resp, cerr := globalClient.Status(ctx, cids[0], c.Bool("local"))
						out <- resp
						chErr <- cerr
						close(out)
					} else if len(cids) > 1 {
						chErr <- globalClient.StatusCids(ctx, cids, c.Bool("local"), out)
					} else {
						filterFlag := c.String("filter")
						filter := api.TrackerStatusFromString(c.String("filter"))
						if filter == api.TrackerStatusUndefined && filterFlag != "" {
							checkErr("parsing filter flag", errors.New("invalid filter name"))
						}
						chErr <- globalClient.StatusAll(ctx, filter, c.Bool("local"), out)
					}
				}()

				formatResponse(c, out, nil)
				err := <-chErr
				formatResponse(c, nil, err)
				return nil
			},
		},
		{
			Name:  "recover",
			Usage: "Recover tracked items in error state",
			Description: `
This command asks Cluster peers to re-track or re-forget CIDs in
error state, usually because the IPFS pin or unpin operation has failed.

The command will wait for any operations to succeed and will return the status
of the item upon completion. Note that, when running on the full sets of tracked
CIDs (without argument), it may take a considerably long time.

When the --local flag is passed, it will only trigger recover
operations on the contacted peer (as opposed to on every peer).
`,
			ArgsUsage: "[CID]",
			Flags: []cli.Flag{
				localFlag(),
			},
			Action: func(c *cli.Context) error {
				cidStr := c.Args().First()
				if cidStr != "" {
					ci, err := api.DecodeCid(cidStr)
					checkErr("parsing cid", err)
					resp, cerr := globalClient.Recover(ctx, ci, c.Bool("local"))
					formatResponse(c, resp, cerr)
				} else {
					out := make(chan api.GlobalPinInfo, 1024)
					errCh := make(chan error, 1)
					go func() {
						defer close(errCh)
						errCh <- globalClient.RecoverAll(ctx, c.Bool("local"), out)
					}()
					formatResponse(c, out, nil)
					err := <-errCh
					formatResponse(c, nil, err)
				}
				return nil
			},
		},

		{
			Name:  "version",
			Usage: "Retrieve cluster version",
			Description: `
This command retrieves the IPFS Cluster version and can be used
to check that it matches the CLI version (shown by -v).
`,
			ArgsUsage: " ",
			Flags:     []cli.Flag{},
			Action: func(c *cli.Context) error {
				resp, cerr := globalClient.Version(ctx)
				formatResponse(c, resp, cerr)
				return nil
			},
		},
		{
			Name:        "health",
			Usage:       "Cluster monitoring information",
			Description: "Cluster monitoring information",
			Subcommands: []cli.Command{
				{
					Name:  "graph",
					Usage: "create a graph displaying connectivity of cluster peers",
					Description: `
This command queries all connected cluster peers and their ipfs peers to generate a
graph of the connections.  Output is a dot file encoding the cluster's connection state.
`,
					Flags: []cli.Flag{
						cli.StringFlag{
							Name:  "file, f",
							Value: "",
							Usage: "sets an output dot-file for the connectivity graph",
						},
						cli.BoolFlag{
							Name:  "all-ipfs-peers",
							Usage: "causes the graph to mark nodes for ipfs peers not directly in the cluster",
						},
					},
					Action: func(c *cli.Context) error {
						resp, cerr := globalClient.GetConnectGraph(ctx)
						if cerr != nil {
							formatResponse(c, resp, cerr)
							return nil
						}
						var w io.WriteCloser
						var err error
						outputPath := c.String("file")
						if outputPath == "" {
							w = os.Stdout
						} else {
							w, err = os.Create(outputPath)
							checkErr("creating output file", err)
						}
						defer w.Close()
						err = makeDot(resp, w, c.Bool("all-ipfs-peers"))
						checkErr("printing graph", err)

						return nil
					},
				},
				{
					Name:  "metrics",
					Usage: "List latest metrics logged by this peer",
					Description: `
This commands displays the latest valid metrics of the given type logged
by this peer for all current cluster peers.

If no argument is provided, the command retrieves all currently existing metric types.

Currently supported metrics depend on the informer component used,
but usually are:

- freespace
- ping
`,
					ArgsUsage: "<metric name>",
					Action: func(c *cli.Context) error {
						metric := c.Args().First()
						if metric == "" {
							resp, cerr := globalClient.MetricNames(ctx)
							formatResponse(c, resp, cerr)
							return nil
						}

						resp, cerr := globalClient.Metrics(ctx, metric)
						formatResponse(c, resp, cerr)
						return nil
					},
				},
				{
					Name:  "alerts",
					Usage: "List the latest expired metric alerts",
					Description: `
This command provides a list of "alerts" that the cluster has seen.

An alert is triggered when one of the metrics seen for a peer expires, and no
new metrics have been received.

Different alerts may be handled in different ways. i.e. ping alerts may
trigger automatic repinnings if configured.
`,
					Action: func(c *cli.Context) error {
						resp, cerr := globalClient.Alerts(ctx)
						formatResponse(c, resp, cerr)
						return nil
					},
				},
				{
					Name:  "bandwidth",
					Usage: "Lists bandwidth stats for libp2p protocols",
					Description: `
This command lists information about bytes sent, received and current bandwidth
rates for each libp2p protocol that the peer uses.
`,
					Action: func(c *cli.Context) error {
						resp, cerr := globalClient.BandwidthByProtocol(ctx)
						formatResponse(c, resp, cerr)
						return nil
					},
				},
			},
		},
		{
			Name:        "ipfs",
			Usage:       "Manage IPFS daemon",
			Description: "Manage IPFS daemon",
			Subcommands: []cli.Command{
				{
					Name:  "gc",
					Usage: "run garbage collection on IPFS repos of cluster peers",
					Description: `
This command will instruct current Cluster peers to run "repo gc" on their
respective IPFS daemons.

When --local flag is passed, it will garbage collect only on the local IPFS
deamon, otherwise on all IPFS daemons.
`,
					Flags: []cli.Flag{
						localFlag(),
					},
					Action: func(c *cli.Context) error {
						resp, cerr := globalClient.RepoGC(ctx, c.Bool("local"))
						formatResponse(c, resp, cerr)
						return nil
					},
				},
			},
		},
		{
			Name:      "commands",
			Usage:     "List all commands",
			ArgsUsage: " ",
			Hidden:    true,
			Action: func(c *cli.Context) error {
				walkCommands(c.App.Commands, "ipfs-cluster-ctl")
				return nil
			},
		},
	}

	err := app.Run(os.Args)
	if err != nil {
		os.Exit(1)
	}
}

func localFlag() cli.BoolFlag {
	return cli.BoolFlag{
		Name:  "local",
		Usage: "run operation only on the contacted peer",
	}
}

func walkCommands(cmds []cli.Command, parentHelpName string) {
	for _, c := range cmds {
		h := c.HelpName
		// Sometimes HelpName is empty
		if h == "" {
			h = fmt.Sprintf("%s %s", parentHelpName, c.FullName())
		}
		fmt.Println(h)
		walkCommands(c.Subcommands, h)
	}
}

func formatResponse(c *cli.Context, resp interface{}, err error) {
	enc := c.GlobalString("encoding")
	if resp == nil && err == nil {
		return
	}

	if err != nil {
		cerr, ok := err.(api.Error)
		if !ok {
			checkErr("", err)
		}
		switch enc {
		case "text":
			textFormatPrintError(cerr)
		case "json":
			jsonFormatPrint(cerr)
		default:
			checkErr("", errors.New("unsupported encoding selected"))
		}
		if cerr.Code == 0 {
			os.Exit(1) // problem with the call
		} else {
			os.Exit(2) // call went fine, response has an error
		}
	}

	switch enc {
	case "text":
		textFormatObject(resp)
	case "json":
		jsonFormatObject(resp)
	default:
		checkErr("", errors.New("unsupported encoding selected"))
	}
}

func parseCredentials(userInput string) (string, string) {
	credentials := strings.SplitN(userInput, ":", 2)
	switch len(credentials) {
	case 1:
		// only username passed in (with no trailing `:`), return empty password
		return credentials[0], ""
	case 2:
		return credentials[0], credentials[1]
	default:
		err := fmt.Errorf("invalid <username>[:<password>] input")
		checkErr("parsing credentials", err)
		return "", ""
	}
}

func handlePinResponseFormatFlags(
	ctx context.Context,
	c *cli.Context,
	pin api.Pin,
	target api.TrackerStatus,
) {

	var status api.GlobalPinInfo
	var cerr error

	if c.Bool("wait") {
		var limit int
		if c.IsSet("wait-limit") {
			limit = c.Int("wait-limit")
		} else {
			limit = 0
			if target == api.TrackerStatusPinned {
				limit = pin.ReplicationFactorMin
			}
		}
		status, cerr = waitFor(pin.Cid, target, c.Duration("wait-timeout"), limit)
		checkErr("waiting for pin status", cerr)
	}

	if c.Bool("no-status") {
		formatResponse(c, pin, nil)
		return
	}

	if !status.Defined() { // no status from "wait"
		time.Sleep(time.Second)
		status, cerr = globalClient.Status(ctx, pin.Cid, false)
	}
	formatResponse(c, status, cerr)
}

func waitFor(
	ci api.Cid,
	target api.TrackerStatus,
	timeout time.Duration,
	limit int,
) (api.GlobalPinInfo, error) {

	ctx := context.Background()

	if timeout > defaultWaitCheckFreq {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, timeout)
		defer cancel()
	}

	fp := client.StatusFilterParams{
		Cid:       ci,
		Local:     false,
		Target:    target,
		CheckFreq: defaultWaitCheckFreq,
		Limit:     limit,
	}

	return client.WaitFor(ctx, globalClient, fp)
}

func parseMetadata(metadata []string) map[string]string {
	metadataMap := make(map[string]string)
	for _, str := range metadata {
		parts := strings.SplitN(str, "=", 2)
		if len(parts) != 2 {
			checkErr("parsing metadata", errors.New("metadata were not in the format key=value"))
		}
		metadataMap[parts[0]] = parts[1]
	}

	return metadataMap
}

// func setupTracing(config tracingConfig) {
// 	if !config.Enable {
// 		return
// 	}

// 	agentEndpointURI := "0.0.0.0:6831"
// 	collectorEndpointURI := "http://0.0.0.0:14268"

// 	if config.JaegerAgentEndpoint != "" {
// 		agentEndpointURI = config.JaegerAgentEndpoint
// 	}
// 	if config.JaegerCollectorEndpoint != "" {
// 		collectorEndpointURI = config.JaegerCollectorEndpoint
// 	}

// 	je, err := jaeger.NewExporter(jaeger.Options{
// 		AgentEndpoint:     agentEndpointURI,
// 		CollectorEndpoint: collectorEndpointURI,
// 		ServiceName:       "ipfs-cluster-ctl",
// 	})
// 	if err != nil {
// 		log.Fatalf("Failed to create the Jaeger exporter: %v", err)
// 	}
// 	// Register/enable the trace exporter
// 	trace.RegisterExporter(je)

//		// For demo purposes, set the trace sampling probability to be high
//		trace.ApplyConfig(trace.Config{DefaultSampler: trace.ProbabilitySampler(1.0)})
//	}
func writeChunksFromChannel(chunks <-chan []byte, outdir, filename string) error {
	// Ensure the output directory exists
	if err := os.MkdirAll(outdir, 0755); err != nil {
		return err
	}

	outpath := filepath.Join(outdir, filename)
	f, err := os.Create(outpath)
	if err != nil {
		return err
	}
	defer f.Close()

	for chunk := range chunks {
		if _, err := f.Write(chunk); err != nil {
			return err
		}
	}

	fmt.Printf("File successfully written to %s\n", outpath)
	return nil
}
func doTheProcess(nn string) []Chunk {
	parsedData, _ := ConvertStringToJSON(nn)
	cidss := make([]Chunk, 0)
	for key, value := range parsedData {
		// if the get node format do not contain data then we will be passing through the nodes inside each shard

		ke, _ := strconv.Atoi(key)
		// Print the CID value from the nested map
		if Cid, exists := value["/"]; exists {
			ch := Chunk{index: ke, cid: Cid}
			cidss = append(cidss, ch)
			sort.Slice(cidss, func(i, j int) bool {
				return cidss[i].index < cidss[j].index
			})

			//GetBytesFromData(nnn)

		}
	}
	return cidss
}

type Chunk struct {
	cid   string
	index int
}

// ConvertStringToJSON parses the input string and converts it to JSON.
func ConvertStringToJSON(input string) (Data, error) {
	// Define a variable to hold the parsed JSON data
	var result Data

	// Parse the input string into JSON format
	err := json.Unmarshal([]byte(input), &result)
	if err != nil {
		return nil, err
	}

	return result, nil
}

type Data map[string]map[string]string
type DataChunk struct {
	Dataa struct {
		Slash struct {
			Bytes string `json:"bytes"`
		} `json:"/"`
	} `json:"Data"`
}
type pinwithmeta struct {
	pin   api.Pin
	index int
	cids  []string
}

func getShardNumber(pinName string) (int, string, error) {
	// Assuming the format of pin.Name() is something like "xxx-shard-i"
	parts := strings.Split(pinName, "-shard-")
	if len(parts) < 2 {
		return -1, "", fmt.Errorf("invalid shard format 1")
	}
	// Convert shard number (i) to integer
	num1 := strings.Split(pinName, ")-")
	if len(num1) < 2 {
		return -1, "", fmt.Errorf("invalid shard format 2")
	}
	num11 := num1[1]
	if strings.Contains(pinName, "Rep") {
		num2 := strings.Split(num11, "Rep")
		if len(num2) < 2 {
			return -1, "", fmt.Errorf("invalid shard format 3")
		}
		num, err := strconv.Atoi(num2[0])
		name := parts[0]
		fmt.Fprintf(os.Stdout, "getShardNumber : name is %s and number is : %d \n", name, num)
		return num, name, err
	} else {
		num, err := strconv.Atoi(num11)
		name := parts[0]
		fmt.Fprintf(os.Stdout, "getShardNumber : name is %s and number is : %d \n", name, num)
		return num, name, err
	}
}
func sortRepairShardsByIndex(repairShards []pinwithmeta) {
	// Sorting c.repairShards slice by index field in increasing order
	sort.Slice(repairShards, func(i, j int) bool {
		return repairShards[i].index < repairShards[j].index
	})
}
func RetrieveCids(ctx context.Context, pinwm pinwithmeta) []Chunk {
	ipfs := globalClient.IPFS(ctx)
	var node map[string]interface{}
	ipfs.DagGet(pinwm.pin.Cid.String(), &node)
	// Marshal node to JSON string
	nodeBytes, err := json.Marshal(node)
	if err != nil {
		log.Fatal(err)
	}

	nodeStr := string(nodeBytes)
	cids := doTheProcess(nodeStr)
	return cids
}

// ecOutputBufferSize is one MiB, consistent with binary chunk sizes.
const ecOutputBufferSize = 1024 * 1024

// ecAsyncWriter uses two reusable buffers: one filling and one being written.
// Only the writer goroutine touches the output file.
type ecWriteResult struct {
	elapsed time.Duration
	err     error
}

type ecAsyncWriter struct {
	ctx     context.Context
	cancel  context.CancelFunc
	free    chan []byte
	ready   chan []byte
	done    chan struct{}
	current []byte
	result  ecWriteResult
}

func newECAsyncWriter(ctx context.Context, file io.Writer) *ecAsyncWriter {
	c, cancel := context.WithCancel(ctx)
	w := &ecAsyncWriter{ctx: c, cancel: cancel, free: make(chan []byte, 2), ready: make(chan []byte, 1), done: make(chan struct{})}
	for i := 0; i < 2; i++ {
		w.free <- make([]byte, ecOutputBufferSize)
	}
	go func() {
		defer close(w.done)
		for b := range w.ready {
			t := time.Now()
			n, err := file.Write(b)
			w.result.elapsed += time.Since(t)
			if err == nil && n != len(b) {
				err = io.ErrShortWrite
			}
			if err != nil {
				w.result.err = err
				w.cancel()
				return
			}
			w.free <- b[:cap(b)]
		}
	}()
	return w
}

func (w *ecAsyncWriter) enqueue(data []byte) error {
	for len(data) > 0 {
		if err := w.ctx.Err(); err != nil {
			return err
		}
		if w.current == nil {
			select {
			case <-w.ctx.Done():
				return w.ctx.Err()
			case b := <-w.free:
				w.current = b[:0]
			}
		}
		n := cap(w.current) - len(w.current)
		if n > len(data) {
			n = len(data)
		}
		w.current = append(w.current, data[:n]...)
		data = data[n:]
		if len(w.current) == cap(w.current) {
			if err := w.flush(); err != nil {
				return err
			}
		}
	}
	return nil
}

func (w *ecAsyncWriter) flush() error {
	if len(w.current) == 0 {
		return nil
	}
	select {
	case <-w.ctx.Done():
		return w.ctx.Err()
	case w.ready <- w.current:
		w.current = nil
		return nil
	}
}

// finish must be called exactly once by the producer. On failure, drain
// already queued writes but do not submit the partially filled buffer.
func (w *ecAsyncWriter) finish(success bool) ecWriteResult {
	var err error
	if success {
		err = w.flush()
	}
	close(w.ready)
	<-w.done
	w.cancel()
	if w.result.err == nil {
		w.result.err = err
	}
	return w.result
}

// RetrieveECWDI processes independent RS groups in file order.
func RetrieveECWDI(ctx context.Context, pinsOfFile []api.Pin, file *os.File,
	filesize uint64, interval float64) (time.Duration, time.Duration, time.Duration, error) {
	var internal, reconstruction, discoveryTime, reuseTime, writeTime, channelTime time.Duration
	var discoveryCount, reuseCount, nbver int
	var written uint64 // bytes accepted by the output pipeline
	var writer *ecAsyncWriter
	var enqueueTime time.Duration
	fail := func(err error) (time.Duration, time.Duration, time.Duration, error) {
		if writer != nil {
			result := writer.finish(false)
			writer = nil
			if result.err != nil {
				err = fmt.Errorf("output writer: %w (retrieval: %v)", result.err, err)
			}
		}
		return internal, discoveryTime + reuseTime, reconstruction, err
	}
	period := time.Duration(interval * float64(time.Second))
	if period <= 0 {
		return fail(fmt.Errorf("invalid ECWDI interval"))
	}
	if filesize == 0 {
		return 0, 0, 0, nil
	}
	if len(pinsOfFile) == 0 {
		return fail(fmt.Errorf("no shard pins found"))
	}
	start := time.Now()
	var or, par int
	// Group by global, one-based shard number, not by slice offset.
	groups := make(map[int]map[int][]pinwithmeta)
	maxGroup := -1
	for _, pin := range pinsOfFile {
		a := strings.SplitN(pin.Name, "(", 2)
		if len(a) != 2 {
			return fail(fmt.Errorf("invalid RS metadata: %s", pin.Name))
		}
		b := strings.SplitN(a[1], ")", 2)
		params := strings.Split(b[0], ",")
		if len(b) != 2 || len(params) != 2 {
			return fail(fmt.Errorf("invalid RS metadata: %s", pin.Name))
		}
		n, e1 := strconv.Atoi(strings.TrimSpace(params[0]))
		k, e2 := strconv.Atoi(strings.TrimSpace(params[1]))
		if e1 != nil || e2 != nil || n <= 0 || k <= 0 || n > 256 || k > 256 || n+k > 256 {
			return fail(fmt.Errorf("invalid RS parameters: %s", pin.Name))
		}
		if or == 0 {
			or, par = n, k
		} else if or != n || par != k {
			return fail(fmt.Errorf("inconsistent RS parameters"))
		}
		index, _, err := getShardNumber(pin.Name)
		if err != nil || index <= 0 {
			return fail(fmt.Errorf("invalid shard number: %s", pin.Name))
		}
		g, pos := (index-1)/(or+par), (index-1)%(or+par)
		if groups[g] == nil {
			groups[g] = make(map[int][]pinwithmeta)
		}
		groups[g][pos] = append(groups[g][pos], pinwithmeta{pin: pin, index: index})
		if g > maxGroup {
			maxGroup = g
		}
	}
	enc, err := reedsolomon.New(or, par)
	if err != nil {
		return fail(err)
	}
	// Fetch internal DAGs concurrently. Keep successful copies of each position.
	type metadataResult struct {
		group, pos int
		shard      pinwithmeta
		err        error
	}
	metadata := make(chan metadataResult, len(pinsOfFile))
	for g, positions := range groups {
		for pos, copies := range positions {
			for _, shard := range copies {
				go func(g, pos int, s pinwithmeta) {
					c, cancel := context.WithTimeout(ctx, time.Minute)
					defer cancel()
					ipfs := globalClient.IPFS(c)
					var node map[string]interface{}
					if err := ipfs.DagGet(s.pin.Cid.String(), &node); err != nil {
						metadata <- metadataResult{group: g, pos: pos, err: err}
						return
					}
					raw, err := json.Marshal(node)
					if err != nil {
						metadata <- metadataResult{group: g, pos: pos, err: err}
						return
					}
					parsed, err := ConvertStringToJSON(string(raw))
					if err != nil {
						metadata <- metadataResult{group: g, pos: pos, err: err}
						return
					}
					chunks := make([]Chunk, 0, len(parsed))
					for key, v := range parsed {
						i, e := strconv.Atoi(key)
						cid, ok := v["/"]
						if e != nil || !ok || cid == "" {
							metadata <- metadataResult{group: g, pos: pos, err: fmt.Errorf("invalid chunk link")}
							return
						}
						chunks = append(chunks, Chunk{index: i, cid: cid})
					}
					sort.Slice(chunks, func(i, j int) bool { return chunks[i].index < chunks[j].index })
					for i, ch := range chunks {
						if i > 0 && ch.index != chunks[i-1].index+1 {
							metadata <- metadataResult{group: g, pos: pos, err: fmt.Errorf("nonconsecutive chunk links")}
							return
						}
						s.cids = append(s.cids, ch.cid)
					}
					if len(s.cids) == 0 {
						metadata <- metadataResult{group: g, pos: pos, err: fmt.Errorf("empty shard DAG")}
						return
					}
					metadata <- metadataResult{group: g, pos: pos, shard: s}
				}(g, pos, shard)
			}
		}
	}
	available := make(map[int]map[int][]pinwithmeta)
	for range pinsOfFile {
		r := <-metadata
		if r.err != nil {
			fmt.Fprintf(os.Stderr, "Shard metadata unavailable: %v\n", r.err)
			continue
		}
		if available[r.group] == nil {
			available[r.group] = make(map[int][]pinwithmeta)
		}
		available[r.group][r.pos] = append(available[r.group][r.pos], r.shard)
	}
	internal = time.Since(start)
	writer = newECAsyncWriter(ctx, file)
	ctx = writer.ctx
	type result struct {
		pos  int
		data []byte
		err  error
	}
	for g := 0; g <= maxGroup && written < filesize; g++ {
		positions := available[g]
		if len(positions) < or {
			return fail(fmt.Errorf("group %d: only %d distinct positions available; need %d", g+1, len(positions), or))
		}
		count := -1
		for _, copies := range positions {
			for _, s := range copies {
				if count < 0 {
					count = len(s.cids)
				} else if count != len(s.cids) {
					return fail(fmt.Errorf("group %d: unequal shard lengths", g+1))
				}
			}
		}
		selected := []int(nil)
		var nextDiscovery time.Time
		for stripe := 0; stripe < count && written < filesize; stripe++ {
			if err := ctx.Err(); err != nil {
				return fail(err)
			}
			discovery := len(selected) != or || !time.Now().Before(nextDiscovery)
			if discovery {
				nextDiscovery = time.Now().Add(period)
			}
			batchStart := time.Now()
			batchCtx, cancel := context.WithTimeout(ctx, time.Minute)
			results := make(chan result, len(positions))
			launched := make(map[int]bool)
			pending := 0
			launch := func(pos int) {
				if launched[pos] || len(positions[pos]) == 0 {
					return
				}
				launched[pos] = true
				pending++
				copies := positions[pos]
				go func(stripe int) {
					ipfs := globalClient.IPFS(batchCtx)
					var last error
					for _, s := range copies {
						reader, e := ipfs.Cat(s.cids[stripe])
						if e != nil {
							last = e
							continue
						}
						data, e := io.ReadAll(reader)
						reader.Close()
						if e == nil && len(data) > 0 {
							results <- result{pos: pos, data: data}
							return
						}
						if e == nil {
							e = fmt.Errorf("empty chunk")
						}
						last = e
					}
					results <- result{pos: pos, err: last}
				}(stripe)
			}
			launchAll := func() {
				for pos := 0; pos < or+par; pos++ {
					launch(pos)
				}
			}
			if discovery {
				launchAll()
			} else {
				for _, pos := range selected {
					launch(pos)
				}
			}
			// A failed selected request triggers fallback; a slow request also
			// triggers fallback at the next discovery deadline.
			fallbackDelay := time.Until(nextDiscovery)
			if fallbackDelay < 0 {
				fallbackDelay = 0
			}
			timer := time.NewTimer(fallbackDelay)
			fallback := timer.C
			if discovery {
				fallback = nil
			}
			shards := make([][]byte, or+par)
			winners := make([]int, 0, or)
			usedFallback := false
			var batchErr error
			for len(winners) < or {
				if pending == 0 {
					if !discovery && !usedFallback {
						usedFallback = true
						launchAll()
					}
					if pending == 0 {
						batchErr = fmt.Errorf("insufficient successful chunks")
						break
					}
				}
				select {
				case <-batchCtx.Done():
					batchErr = batchCtx.Err()
				case <-fallback:
					fallback = nil
					usedFallback = true
					launchAll()
				case r := <-results:
					pending--
					if r.err != nil {
						if !discovery && !usedFallback {
							usedFallback = true
							launchAll()
						}
						continue
					}
					if shards[r.pos] == nil {
						shards[r.pos] = r.data
						winners = append(winners, r.pos)
					}
				}
				if batchErr != nil {
					break
				}
			}
			timer.Stop()
			cancel()
			elapsed := time.Since(batchStart)
			if discovery || usedFallback {
				discoveryTime += elapsed
				discoveryCount++
			} else {
				reuseTime += elapsed
				reuseCount++
			}
			if batchErr != nil {
				return fail(fmt.Errorf("group %d stripe %d: %w", g+1, stripe+1, batchErr))
			}
			if discovery || usedFallback {
				selected = append([]int(nil), winners...)
			}
			// Preserve original index logs.
			chStart := time.Now()
			reconstruct := false
			for _, pos := range winners {
				fmt.Fprintf(os.Stdout, "Index : %d\n", pos)
				if pos >= or {
					reconstruct = true
				}
			}
			channelTime += time.Since(chStart)
			if reconstruct {
				t := time.Now()
				nbver++
				if err := enc.Reconstruct(shards); err != nil {
					return fail(fmt.Errorf("group %d stripe %d reconstruction: %w", g+1, stripe+1, err))
				}
				ok, err := enc.Verify(shards)
				if err != nil || !ok {
					return fail(fmt.Errorf("group %d stripe %d verification failed: %v", g+1, stripe+1, err))
				}
				reconstruction += time.Since(t)
			}
			t := time.Now()
			for pos := 0; pos < or && written < filesize; pos++ {
				data := shards[pos]
				if len(data) == 0 {
					return fail(fmt.Errorf("missing original chunk"))
				}
				if remaining := filesize - written; uint64(len(data)) > remaining {
					data = data[:int(remaining)]
				}
				if err := writer.enqueue(data); err != nil {
					return fail(err)
				}
				written += uint64(len(data))
			}
			enqueueTime += time.Since(t)
		}
	}
	if written != filesize {
		return fail(fmt.Errorf("incomplete file: wrote %d of %d bytes", written, filesize))
	}
	output := writer.finish(true)
	writer = nil
	if output.err != nil {
		return fail(output.err)
	}
	writeTime = output.elapsed
	fmt.Fprintf(os.Stdout, "New log buffer enqueue time is : %s\n", enqueueTime)
	fmt.Fprintf(os.Stdout, "New log download time six six is : %s\n", reuseTime)
	fmt.Fprintf(os.Stdout, "New log download time six nine is : %s\n", discoveryTime)
	fmt.Fprintf(os.Stdout, "New log number of six six stripes is : %d\n", reuseCount)
	fmt.Fprintf(os.Stdout, "New log number of six nine stripes is : %d\n", discoveryCount)
	fmt.Fprintf(os.Stdout, "New log write time is : %s\n", writeTime)
	fmt.Fprintf(os.Stdout, "New log reconstruction and verification time is : %s\n", reconstruction)
	fmt.Fprintf(os.Stdout, "New log number of reconstructions is : %d\n", nbver)
	fmt.Fprintf(os.Stdout, "New log read from channel time is : %s\n", channelTime)
	return internal, discoveryTime + reuseTime, reconstruction, nil
}
