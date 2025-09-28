import sys
from MessageQueue import MessageQueue
from datetime import datetime, timedelta
import asyncio
"""
    @className--> Node
    @purpose--> It creates the nodes and its features which will help
            in creating the network needed for Anti-Entropy. Opting to
		(a)push-->(b)pull system as num nodes is not predefined.
    @features--> 1. anticlockNodeAddress: It stores address of the nrevious site/node
                2. clockwiseNodeAddress: It stores the next site/node address
                3. recievedMessageTuple: It stores message recieved from site/node
                4. sentMessageTuple: It stores all sent msg to sites
                5. isInfected: If a site is infected or not.
    @message format: (site, timestamp, message)
    @methods--> None
"""
class Node:
    def __init__(self, site_name: str):
        self.siteName = site_name
        self.anticlockNodeAddress = None
        self.clockwiseNodeAddress = None
        self.recievedMessageTuple = ()
        self.sentMessageTuple = ()
        self.isInfected = False

class Network:
    def __init__(self):
        self.messageQueue = MessageQueue()
        self.headNode = None
        self.lastNode = None
        #let it be the max time a message takes to propogate
        #self.msgPropogateThreshold = timedelta(hours = 0.6)
        self.count = 0
    
    def isNetworkEmpty(self):
        if(self.headNode != None):
            return False
        return True
    
    def traverseSites(self, index: int):
        if(self.isNetworkEmpty() == True):
            return "Network doesn't have sites/nodes..."
        try:
            temp = self.headNode
            i = 0
            while True:
                if(i == index-1):
                    return temp
                if(temp.clockwiseNodeAddress == self.headNode):
                    break
                else:
                    temp = temp.clockwiseNodeAddress
                    i += 1
        except:
            raise Exception("wrong site name!!")

    def addSites(self, atIndex: int, site_name: str):
        node = Node(site_name)

        if(self.isNetworkEmpty() == True):
            self.headNode = node
            self.lastNode = self.headNode
            self.headNode.anticlockNodeAddress = self.lastNode
            self.headNode.clockwiseNodeAddress = self.lastNode
            self.lastNode.anticlockNodeAddress = self.headNode
            self.lastNode.clockwiseNodeAddress = self.headNode
            self.count += 1
            return
        elif(atIndex == self.count+1):
            temp = self.lastNode
            self.lastNode = node
            temp.clockwiseNodeAddress = self.lastNode
            self.lastNode.anticlockNodeAddress = temp
            self.lastNode.clockwiseNodeAddress = self.headNode
            self.headNode.anticlockNodeAddress = self.lastNode
            self.count += 1
            return

        if((atIndex > self.count) or (atIndex < 0)):
            return "Invalid Index..."
        
        try:
            siteAtIndex = self.traverseSites(atIndex)
            node.clockwiseNodeAddress = siteAtIndex.clockwiseNodeAddress
            siteAtIndex.clockwiseNodeAddress = node
            node.anticlockNodeAddress = siteAtIndex
            node.clockwiseNodeAddress.anticlockNodeAddress = node
            self.lastNode = self.headNode.anticlockNodeAddress
            self.count += 1
        except:
            raise Exception("Could not add site!!")
        return
    
    #This method can be used to check if a site has any new update or not.
    async def checkMessageUpdates(self, senderSiteNum: int):
        if(self.messageQueue.isMsgQueueEmpty() == True):
            return "Message Queue is empty..."
        
        tmp = self.messageQueue.firstMsg
        senderSite = self.traverseSites(senderSiteNum).clockwiseNodeAddress
        while tmp:
            if((tmp.msg[0] == senderSite.siteName)
               or
               (tmp.msg[0] == senderSite.siteName)):
                holdMsg = tmp.msg
                print("New update: {}".format(holdMsg))
                return [holdMsg, True]
            tmp = tmp.next
        return [None, False]


    async def sendMessageToASite(self, msg: str, senderSiteNum: int, recieverSiteNum: int):
        senderSite = self.traverseSites(senderSiteNum).clockwiseNodeAddress
        recieverSite = self.traverseSites(recieverSiteNum).clockwiseNodeAddress
        try:
            if((recieverSite == senderSite.clockwiseNodeAddress)
            or 
            (recieverSite == senderSite.anticlockNodeAddress)):
                message = (senderSite.siteName, datetime.now().timestamp, msg)
                self.messageQueue.insertMsgIntoQueue(message)
                senderSite.sentMessageTuple = senderSite.sentMessageTuple + ((recieverSite.siteName, datetime.now(), msg))
        except:
            raise Exception("Message could not be sent. Please check credentials!!!")
        return


    async def recieveMessageFromASite(self, recieverSiteNum: int, senderSiteNum: int):
        try:
            senderSite = self.traverseSites(senderSiteNum).clockwiseNodeAddress
            recieverSite = self.traverseSites(recieverSiteNum).clockwiseNodeAddress
            tmp = self.messageQueue.firstMsg
            while tmp:
                holdMsg = tmp.msg
                if((holdMsg[0] == senderSite.siteName)
                   or
                   (holdMsg[0] == senderSite.siteName)):
                    if((holdMsg[0] == recieverSite.clockwiseNodeAddress.siteName)
                       or
                       (holdMsg[0] == recieverSite.anticlockNodeAddress.siteName)):
                        if(holdMsg not in recieverSite.recievedMessageTuple):
                            recieverSite.recievedMessageTuple = recieverSite.recievedMessageTuple + (holdMsg)
                            print(recieverSite.recievedMessageTuple)
                            self.messageQueue.deleteMessageFromAnyplace(tmp)
                            sys.exit()
                tmp = tmp.next
        except:
            raise Exception("No new msg/Updates!!!")
        return
    
    async def markInfectedNode(self):
        oneHour = timedelta(hours= 1)
        tmp = self.headNode
        while tmp.clockwiseNodeAddress != self.headNode:
            pullTimestampDiff = datetime.now().timestamp - tmp.recievedMessageTuple[-1][1]
            pushTimestampDiff = datetime.now().timestamp - tmp.sentMessageTuple[-1][1]
            if((pushTimestampDiff > oneHour)
               and
               (pullTimestampDiff > oneHour)):
                tmp.isInfected = True
            tmp = tmp.clockwiseNodeAddress
        return
    
    async def deleteInfectedNodes(self):
        tmp = self.headNode
        i = 0
        while i < self.count:
            if(tmp.isInfected == True):
                holdNode = tmp
                holdNode.anticlockNodeAddress.clockwiseNodeAddress = holdNode.clockwiseNodeAddress
                holdNode.clockwiseNodeAddress.anticlockNodeAddress = holdNode.anticlockNodeAddress
                self.count -= 1
                tmp = tmp.clockwiseNodeAddress
            else:
                tmp = tmp.clockwiseNodeAddress
                i += 1
        return
    
    def viewNetwork(self):
        temp = self.headNode
        i = 0
        while i < self.count:
            print(temp.siteName)
            print(temp.anticlockNodeAddress.siteName)
            print(temp.clockwiseNodeAddress.siteName)
            print(temp.recievedMessageTuple)
            print(temp.sentMessageTuple)
            print(temp.isInfected)
            print("\n")
            temp = temp.clockwiseNodeAddress
            i += 1


if __name__ == '__main__':
    network = Network()

    #add sites
    network.addSites(0, 'S1')
    network.addSites(1, 'S2')
    network.addSites(2, 'S3')
    network.addSites(3, 'S4')
    network.addSites(4, 'S5')

    #traverse
    #print(network.traverseSites(3))

    #insert at an index
    network.addSites(3, 'S6')
    print("firstsite: {}, lastsite: {}".format(network.headNode.siteName, network.lastNode.siteName))
    print("num sites: {}".format(network.count))

    #add site at last
    network.addSites(7, 'S7')
    print("firstsite: {}, lastsite: {}".format(network.headNode.siteName, network.lastNode.siteName))
    print("num sites: {}".format(network.count))

    #view network
    network.viewNetwork()

    #send message to a site
    print("Pushing message to msg queue...")
    asyncio.run(network.sendMessageToASite("this is jayanta", 1, 2))
    asyncio.run(network.sendMessageToASite("this is coimbatore", 3, 4))
    network.messageQueue.traverseQueue()

    #check if a site got any new update/msg
    print("Checking for new update...")
    asyncio.run(network.checkMessageUpdates(1))
    asyncio.run(network.checkMessageUpdates(3))

    #pull message from msg queue
    print("Pulling message from msg queue...")
    asyncio.run(network.recieveMessageFromASite(2, 1))
    asyncio.run(network.recieveMessageFromASite(4, 3))